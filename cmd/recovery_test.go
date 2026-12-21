// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"flag"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	d "github.com/llm-d/llm-d-resiliency-operator/internal/workload/lws/discovery"
)

func TestNamespaceSetup(t *testing.T) {
	t.Parallel()
	for _, tc := range []string{
		"valid", "no-election", "no-namespace", "invalid", "legacy", "no-router",
		"no-launch-key", "bootstrap",
	} {
		t.Run(tc, func(t *testing.T) {
			t.Parallel()
			flags := flag.NewFlagSet("operator", flag.ContinueOnError)
			var conf recoveryOptions
			conf.flags(flags)
			if err := flags.Parse([]string{"--recovery-namespace=serving"}); err != nil {
				t.Fatal(err)
			}
			options := ctrl.Options{LeaderElection: true, LeaderElectionID: "iro-election", Scheme: runtime.NewScheme()}
			switch tc {
			case "no-election":
				options.LeaderElection = false
			case "no-namespace":
				conf.namespace = ""
				conf.resize = true
			case "invalid":
				conf.namespace = "ALL"
			case "no-router":
				conf.resize = true
				conf.launcherKey = "mounted"
			case "no-launch-key":
				conf.resize = true
				conf.gateway = "http://router"
			case "bootstrap":
				conf.bootstrap = true
			}
			err := conf.configure(&options, tc == "legacy")
			if tc != "valid" {
				if err == nil {
					t.Fatal("invalid manager configuration accepted")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(options.Cache.DefaultNamespaces) != 1 || options.LeaderElectionNamespace != "serving" ||
				!options.Scheme.Recognizes(api.GroupVersion.WithKind("EngineGroup")) || conf.resize || conf.bootstrap {
				t.Fatal("unexpected namespace, scheme or defaults")
			}
			if _, ok := options.Cache.DefaultNamespaces["serving"]; !ok {
				t.Fatal("unscoped cache")
			}
			if len(options.Cache.ByObject) != 1 {
				t.Fatal("required policy watch missing")
			}
			for obj, filter := range options.Cache.ByObject {
				if _, ok := obj.(*corev1.ConfigMap); !ok || filter.Field == nil ||
					!filter.Field.Matches(fields.Set{"metadata.name": "iro-config"}) ||
					filter.Field.Matches(fields.Set{"metadata.name": "other"}) {
					t.Fatal("policy watch is not name scoped")
				}
			}
		})
	}
}

func TestOptionalParentAPI(t *testing.T) {
	t.Parallel()
	mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{d.SetGVK.GroupVersion(), api.GroupVersion, d.ParentGVK.GroupVersion()})
	mapper.Add(api.GroupVersion.WithKind("EngineGroup"), meta.RESTScopeNamespace)
	if _, err := parentsAvailable(mapper); err == nil {
		t.Fatal("started without LWS")
	}
	mapper.Add(d.SetGVK, meta.RESTScopeNamespace)
	if found, err := parentsAvailable(mapper); err != nil || found {
		t.Fatal("standalone requires parent", err)
	}
	mapper.Add(d.ParentGVK, meta.RESTScopeNamespace)
	if found, err := parentsAvailable(mapper); err != nil || !found {
		t.Fatal("parent watch missing", err)
	}
}
