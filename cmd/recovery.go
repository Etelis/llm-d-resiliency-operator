// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/sglang"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
	"github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

type recoveryOptions struct {
	lease     *recoveryLease
	namespace string
	container string
	resize    bool
	sglang    sglang.Options
}

func (opts *recoveryOptions) flags(flags *flag.FlagSet) {
	flags.StringVar(&opts.namespace, "recovery-namespace", "", "Watch enrolled LWS replicas in this namespace.")
	flags.StringVar(&opts.container, "recovery-container", "engine", "Name of the container running each engine.")
	flags.BoolVar(&opts.resize, "enable-live-resize", false, "Allow native recovery of enrolled replicas.")
	opts.sglang.BindFlags(flags)
}

func (opts *recoveryOptions) configure(options *ctrl.Options, legacy bool) error {
	if opts.namespace == "" && !opts.resize {
		return nil
	}
	if len(validation.IsDNS1123Label(opts.namespace)) != 0 || legacy || !options.LeaderElection ||
		len(validation.IsDNS1123Subdomain(options.LeaderElectionID)) != 0 {
		return errors.New("recovery requires one namespace, --leader-elect and disabled --enable-engine-ft")
	}
	if len(validation.IsDNS1123Label(opts.container)) != 0 {
		return errors.New("invalid recovery container")
	}
	options.Cache.DefaultNamespaces = map[string]cache.Config{opts.namespace: {}}
	options.Cache.ByObject = map[client.Object]cache.ByObject{
		&corev1.ConfigMap{}: {Field: fields.OneTermEqualSelector("metadata.name", recovery.ConfigName)},
	}
	options.LeaderElectionNamespace = opts.namespace
	return api.AddToScheme(options.Scheme)
}

func parentsAvailable(mapper meta.RESTMapper) (bool, error) {
	for _, kind := range []schema.GroupVersionKind{api.GroupVersion.WithKind("LWSRecovery"), discovery.SetGVK} {
		if _, err := mapper.RESTMapping(kind.GroupKind(), kind.Version); err != nil {
			return false, err
		}
	}
	kind := discovery.ParentGVK
	_, err := mapper.RESTMapping(kind.GroupKind(), kind.Version)
	if meta.IsNoMatchError(err) {
		return false, nil
	}
	return err == nil, err
}

func (opts *recoveryOptions) setup(mgr ctrl.Manager, engineOptions *vllm.Options) error {
	if opts.namespace == "" {
		return nil
	}
	parents, err := parentsAvailable(mgr.GetRESTMapper())
	if err != nil {
		return err
	}
	vllmDriver, err := vllm.NewRuntime(engineOptions, opts.resize, opts.lease.wrap)
	if err != nil {
		return err
	}
	sglangDriver, err := sglang.NewRuntime(&opts.sglang, opts.resize, opts.lease.wrap)
	if err != nil {
		return err
	}
	reader, writer := mgr.GetAPIReader(), mgr.GetClient()
	src := discovery.LWS{
		Namespace: opts.namespace, Reader: reader, Container: opts.container,
		StandaloneOnly: !parents,
	}
	rec := &enginegroup.Reconciler{
		Namespace: opts.namespace, Reader: reader, Client: writer, Discovery: &src,
		Disruption: &discovery.DisruptionPolicy{Reader: reader, Namespace: opts.namespace},
		Engines:    map[string]recovery.Plugin{"vllm": vllmDriver, "sglang": sglangDriver},
		Timeout:    2 * max(engineOptions.Timeout, opts.sglang.Timeout), Enabled: opts.resize,
		Ops:      &discovery.Operations{Client: writer, Reader: reader, Namespace: opts.namespace},
		Recorder: mgr.GetEventRecorder("iro-engine-group"),
	}
	affected := handler.EnqueueRequestsFromMapFunc(src.Affected)
	// Status writes are our own. Deletion must still wake finalization.
	updates := predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		return e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() ||
			e.ObjectNew.GetUID() != e.ObjectOld.GetUID() ||
			e.ObjectNew.GetDeletionTimestamp() != nil && e.ObjectOld.GetDeletionTimestamp() == nil
	}}
	b := ctrl.NewControllerManagedBy(mgr).Named("iro-engine-group").
		For(discovery.Set()).
		Owns(&api.LWSRecovery{}, builder.WithPredicates(updates)).
		Watches(&corev1.ConfigMap{}, affected).Watches(&corev1.Pod{}, affected).
		WithOptions(controller.Options{MaxConcurrentReconciles: 4})
	if parents {
		b = b.Watches(discovery.Parent(), affected)
	}
	return b.Complete(rec)
}
