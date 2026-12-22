// Copyright 2026 The Kubernetes Authors.
// SPDX-License-Identifier: Apache-2.0

// A fork-only experiment. Requires a disposable kind cluster and the project CRDs.
package main

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync/atomic"
	"time"

	core "k8s.io/api/core/v1"
	netv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	metrics "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	sb "sigs.k8s.io/agent-sandbox/api/v1beta1"
	corectrl "sigs.k8s.io/agent-sandbox/controllers"
	ext "sigs.k8s.io/agent-sandbox/extensions/api/v1beta1"
	controllers "sigs.k8s.io/agent-sandbox/extensions/controllers"
	"sigs.k8s.io/agent-sandbox/extensions/controllers/queue"
	asmetrics "sigs.k8s.io/agent-sandbox/internal/metrics"
)

func must(err error) {
	if err != nil { panic(err) }
}

type seenQueue struct {
	queue.SandboxQueue
	seen chan string
}

func (q *seenQueue) Add(pool string, key queue.SandboxKey) {
	q.SandboxQueue.Add(pool, key)
	select { case q.seen <- key.Name: default: }
}

type observeWrites struct {
	client.Client
	guarded atomic.Bool
}

func (c *observeWrites) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	rv := obj.GetResourceVersion()
	err := c.Client.Patch(ctx, obj, patch, opts...)
	if cl, ok := obj.(*ext.SandboxClaim); ok {
		fmt.Printf("Claim patch base=%s new=%s assignment=%q conflict=%v\n",rv,cl.ResourceVersion,cl.Annotations[ext.AssignedSandboxNameAnnotation],apierrors.IsConflict(err))
		if apierrors.IsConflict(err) { c.guarded.Store(true) }
	}
	return err
}

func eventually(ctx context.Context, check func() bool) {
	for !check() {
		select {
		case <-ctx.Done(): panic(ctx.Err())
		case <-time.After(25*time.Millisecond):
		}
	}
}

func main() {
	mode := os.Args[1]
	if (mode != "baseline" && mode != "fixed") || os.Getenv("PROBE_CLUSTER") != "kind-claim-guard" { panic("use the disposable test cluster") }
	ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
	defer cancel()
	scheme := runtime.NewScheme()
	must(core.AddToScheme(scheme))
	must(netv1.AddToScheme(scheme))
	must(sb.AddToScheme(scheme))
	must(ext.AddToScheme(scheme))
	cfg := ctrl.GetConfigOrDie()
	cfg.QPS, cfg.Burst = 100, 150
	api, err := client.New(cfg, client.Options{Scheme:scheme})
	must(err)
	ns := "guard-"+mode
	must(api.Create(ctx, &core.Namespace{ObjectMeta:meta.ObjectMeta{Name:ns}}))
	obj := func(name string) meta.ObjectMeta { return meta.ObjectMeta{Name:name,Namespace:ns} }
	blueprint := sb.SandboxBlueprint{PodTemplate:sb.PodTemplate{Spec:core.PodSpec{Containers:[]core.Container{{Name:"app",Image:"registry.k8s.io/pause:3.10"}}}}}
	template := &ext.SandboxTemplate{ObjectMeta:obj("tpl"),Spec:ext.SandboxTemplateSpec{SandboxBlueprint:blueprint}}
	must(api.Create(ctx, template))
	pool := &ext.SandboxWarmPool{ObjectMeta:obj("pool"),Spec:ext.SandboxWarmPoolSpec{TemplateRef:ext.SandboxTemplateRef{Name:template.Name}}}
	must(api.Create(ctx, pool))
	for i := 1; i <= 3; i++ {
		member := &sb.Sandbox{ObjectMeta:obj(fmt.Sprintf("member-%d",i)),Spec:sb.SandboxSpec{SandboxBlueprint:blueprint}}
		member.Labels = map[string]string{sb.SandboxWarmPoolLabel:corectrl.NameHash(pool.Name),sb.SandboxTemplateRefHashLabel:controllers.SandboxTemplateRefHash(template.Name)}
		must(controllerutil.SetControllerReference(pool,member,scheme))
		must(api.Create(ctx, member))
		member.Status.PodIPs=[]string{fmt.Sprintf("10.0.0.%d",i)}
		member.Status.Conditions=[]meta.Condition{{Type:string(sb.SandboxConditionReady),Status:meta.ConditionTrue,Reason:"Ready",LastTransitionTime:meta.Now()}}
		must(api.Status().Update(ctx, member))
	}
	// Only delay Claim event delivery. Never modify data returned by the API or cache.
	var armed atomic.Bool
	resume := make(chan struct{})
	delayed := make(chan struct{},1)
	transform := func(x any) (any,error) {
		if armed.Load() {
			select { case delayed<-struct{}{}: default: }
			select { case <-resume: case <-ctx.Done(): }
		}
		return x,nil
	}
	mgr,err:=ctrl.NewManager(cfg,ctrl.Options{
		Scheme:scheme,Metrics:metrics.Options{BindAddress:"0"},HealthProbeBindAddress:"0",
		Cache:cache.Options{DefaultNamespaces:map[string]cache.Config{ns:{}}, ByObject:map[client.Object]cache.ByObject{&ext.SandboxClaim{}:{Transform:transform}}},
	})
	must(err)
	must(mgr.GetFieldIndexer().IndexField(ctx,&ext.SandboxWarmPool{},ext.TemplateRefField,func(x client.Object) []string {return []string{x.(*ext.SandboxWarmPool).Spec.TemplateRef.Name}}))
	observed:=&observeWrites{Client:mgr.GetClient()}
	q:=&seenQueue{SandboxQueue:queue.NewSimpleSandboxQueue(),seen:make(chan string,32)}
	r:=&controllers.SandboxClaimReconciler{Client:observed,APIReader:mgr.GetAPIReader(),Scheme:scheme,WarmSandboxQueue:q,Tracer:asmetrics.NewNoOp()}
	must(r.SetupWithManager(mgr,1))
	done:=make(chan error,1)
	go func(){done<-mgr.Start(ctx)}()
	seen:=map[string]bool{}
	for len(seen)<3 {
		select {
		case name:=<-q.seen:seen[name]=true
		case err:=<-done:panic(fmt.Sprint("manager stopped ",err))
		case <-ctx.Done():panic("pool members not observed")
		}
	}
	cl:=&ext.SandboxClaim{ObjectMeta:obj("claim"),Spec:ext.SandboxClaimSpec{WarmPoolRef:ext.SandboxWarmPoolRef{Name:pool.Name}}}
	must(api.Create(ctx,cl))
	key:=client.ObjectKeyFromObject(cl)
	read:=func() *ext.SandboxClaim {
		cur:=&ext.SandboxClaim{}
		must(api.Get(ctx,key,cur))
		return cur
	}
	owned:=func() []string {
		var list sb.SandboxList
		must(api.List(ctx,&list,client.InNamespace(ns)))
		var names []string
		for i:=range list.Items {
			if meta.IsControlledBy(&list.Items[i],cl) {names=append(names,list.Items[i].Name)}
		}
		sort.Strings(names)
		return names
	}
	eventually(ctx,func()bool{
		c:=read()
		cached:=&ext.SandboxClaim{}
		return c.Status.SandboxStatus.Name!="" && c.Annotations[asmetrics.ClaimFirstReadyAnnotation]!="" && mgr.GetClient().Get(ctx,key,cached)==nil && cached.ResourceVersion==c.ResourceVersion
	})
	a:=read()
	first:=a.Status.SandboxStatus.Name
	fmt.Printf("%s initial claim rv=%s sandbox=%s owned=%v\n",mode,a.ResourceVersion,first,owned())
	observed.guarded.Store(false)
	armed.Store(true)
	must(api.Delete(ctx,&sb.Sandbox{ObjectMeta:obj(first)}))
	select { case <-delayed: case <-ctx.Done():panic("no delayed event") }
	eventually(ctx,func()bool{
		c:=read()
		if c.Status.SandboxStatus.Name==first || c.Status.SandboxStatus.Name=="" {return false}
		if mode=="baseline"{return len(owned())>=2}
		return observed.guarded.Load()
	})
	fmt.Printf("%s during delay: assignment=%q status=%q owned=%v conflict=%v\n",mode,read().Annotations[ext.AssignedSandboxNameAnnotation],read().Status.SandboxStatus.Name,owned(),observed.guarded.Load())
	armed.Store(false)
	close(resume)
	eventually(ctx, func()bool{
		c:=read()
		cached:=&ext.SandboxClaim{}
		return c.Status.SandboxStatus.Name!="" && c.Annotations[ext.AssignedSandboxNameAnnotation]==c.Status.SandboxStatus.Name && mgr.GetClient().Get(ctx,key,cached)==nil && cached.ResourceVersion==c.ResourceVersion
	})
	time.Sleep(time.Second)
	final:=read()
	names:=owned()
	fmt.Printf("%s settled: assignment=%q status=%q owned=%v\n",mode,final.Annotations[ext.AssignedSandboxNameAnnotation],final.Status.SandboxStatus.Name,names)
	if mode=="baseline" && len(names)!=2 {panic("baseline did not double-adopt")}
	if mode=="fixed" && (len(names)!=1 || names[0]!=final.Status.SandboxStatus.Name || names[0]!=final.Annotations[ext.AssignedSandboxNameAnnotation] || names[0]==first || !observed.guarded.Load()) {panic("replacement lost")}
	cancel()
	must(<-done)
}
