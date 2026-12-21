// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"flag"
	"os"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	"github.com/llm-d/llm-d-resiliency-operator/internal/controller/enginegroup"
	"github.com/llm-d/llm-d-resiliency-operator/internal/engine/vllm"
	"github.com/llm-d/llm-d-resiliency-operator/internal/observer"
	"github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/repairbudget"
	"github.com/llm-d/llm-d-resiliency-operator/internal/routing"
	"github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

type recoveryOptions struct {
	lease       *recoveryLease
	namespace   string
	container   string
	resize      bool
	bootstrap   bool
	launcherKey string
	gateway     string
	gatewayKey  string
	port        int
	launcher    int
	rpc         int
}

func (opts *recoveryOptions) flags(flags *flag.FlagSet) {
	flags.StringVar(&opts.namespace, "recovery-namespace", "", "Watch enrolled LWS replicas in this namespace.")
	flags.StringVar(&opts.container, "recovery-container", "engine", "Name of the container running each engine.")
	flags.BoolVar(&opts.resize, "enable-live-resize", false, "Allow gated live recovery of opted-in decode groups.")
	flags.BoolVar(&opts.bootstrap, "enable-replica-bootstrap", false, "Start pristine replicas using the gated launcher.")
	flags.StringVar(&opts.launcherKey, "recovery-launcher-key-file", "", "File containing the independent launcher key.")
	flags.StringVar(&opts.gateway, "recovery-router", "", "Base URL of the pinned inference route.")
	flags.StringVar(&opts.gatewayKey, "recovery-router-key-file", "", "File containing a separate inference gateway token.")
	flags.IntVar(&opts.port, "recovery-gate-port", 8200, "Gate port exposed to the picker.")
	flags.IntVar(&opts.launcher, "recovery-launcher-port", 9256, "Per-Pod standby launcher port.")
	flags.IntVar(&opts.rpc, "recovery-rpc-port", 13345, "Engine RPC port used by the joining member.")
}

func (opts *recoveryOptions) configure(options *ctrl.Options, legacy bool) error {
	if opts.namespace == "" && !opts.resize && !opts.bootstrap && opts.launcherKey == "" &&
		opts.gateway == "" && opts.gatewayKey == "" {
		return nil
	}
	if len(validation.IsDNS1123Label(opts.namespace)) != 0 || legacy || !options.LeaderElection ||
		len(validation.IsDNS1123Subdomain(options.LeaderElectionID)) != 0 {
		return errors.New("recovery requires one namespace, --leader-elect and disabled --enable-engine-ft")
	}
	if len(validation.IsDNS1123Label(opts.container)) != 0 || opts.port < 1 || opts.port > 65535 ||
		opts.port == opts.launcher || opts.resize && (opts.gateway == "" || opts.launcherKey == "") ||
		!opts.resize && (opts.gateway != "" || opts.gatewayKey != "" || opts.launcherKey != "" || opts.bootstrap) {
		return errors.New("invalid recovery container, gate port or router options")
	}
	options.Cache.DefaultNamespaces = map[string]cache.Config{opts.namespace: {}}
	options.Cache.ByObject = map[client.Object]cache.ByObject{
		&corev1.ConfigMap{}: {Field: fields.OneTermEqualSelector("metadata.name", recovery.ConfigName)},
	}
	options.LeaderElectionNamespace = opts.namespace
	return api.AddToScheme(options.Scheme)
}

func (opts *recoveryOptions) traffic(timeout time.Duration) (enginegroup.Traffic, error) {
	token := ""
	if opts.gatewayKey != "" {
		data, err := os.ReadFile(opts.gatewayKey)
		if err != nil {
			return nil, err
		}
		token = strings.TrimSpace(string(data))
		if token == "" {
			return nil, errors.New("empty gateway token")
		}
	}
	return routing.New(opts.gateway, token, opts.port, timeout, opts.lease.wrap)
}

func parentsAvailable(mapper meta.RESTMapper) (bool, error) {
	for _, kind := range []schema.GroupVersionKind{api.GroupVersion.WithKind("EngineGroup"), discovery.SetGVK} {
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
	if opts.resize && (engineOptions.APIPort == opts.port || opts.rpc == opts.port ||
		opts.rpc == engineOptions.APIPort || opts.rpc == opts.launcher) {
		return errors.New("recovery ports must be distinct")
	}
	live := vllm.LiveOptions{
		Enabled: opts.resize, Bootstrap: opts.bootstrap, LauncherKeyFile: opts.launcherKey,
		LauncherPort: opts.launcher, RPCPort: opts.rpc,
	}
	driver, err := vllm.NewRuntime(engineOptions, live, opts.lease.wrap)
	if err != nil {
		return err
	}
	var traffic enginegroup.Traffic
	if opts.resize {
		traffic, err = opts.traffic(engineOptions.Timeout)
		if err != nil {
			return err
		}
	}
	scheduler := observer.New(driver, 2*engineOptions.Timeout)
	if err := mgr.Add(scheduler); err != nil {
		return err
	}
	reader, writer := mgr.GetAPIReader(), mgr.GetClient()
	src := discovery.Source{
		Namespace: opts.namespace, Reader: reader, Container: opts.container, Engine: "vllm",
		StandaloneOnly: !parents,
	}
	binder := discovery.Reconciler{Source: src, Client: writer}
	if err := binder.Setup(mgr, parents); err != nil {
		return err
	}
	rec := &enginegroup.Reconciler{
		Namespace: opts.namespace, Reader: reader, Client: writer, Source: &src, Engine: driver, Observer: scheduler,
		Budget: &repairbudget.Ledger{Reader: reader, Writer: writer}, Traffic: traffic, Enabled: opts.resize,
		Ops:      &discovery.Operations{Client: writer, Reader: reader, Namespace: opts.namespace, Port: opts.port},
		Recorder: mgr.GetEventRecorder("iro-engine-group"),
	}
	affected := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		return src.Affected(ctx, writer, obj)
	})
	builder := ctrl.NewControllerManagedBy(mgr).Named("iro-engine-group").For(&api.EngineGroup{}).
		Watches(&corev1.ConfigMap{}, affected).Watches(&corev1.Pod{}, affected).Watches(discovery.Set(), affected).
		WatchesRawSource(source.Channel(scheduler.Events, &handler.EnqueueRequestForObject{})).
		WithOptions(controller.Options{MaxConcurrentReconciles: 4})
	if parents {
		builder = builder.Watches(discovery.Parent(), affected)
	}
	return builder.Complete(rec)
}
