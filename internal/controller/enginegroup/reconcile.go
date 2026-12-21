// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package enginegroup reconciles one observed replica and owns its status.
package enginegroup

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
	"github.com/llm-d/llm-d-resiliency-operator/internal/repairbudget"
)

type Source interface {
	Inspect(context.Context, *api.EngineGroup) (*r.Topology, error)
}
type Observer interface {
	Watch(types.NamespacedName, types.UID, *r.Target, time.Duration) r.Observation
	Forget(types.NamespacedName)
}
type Operations interface {
	Route(context.Context, *api.EngineGroup, *r.Topology, bool) (bool, error)
	Replace(context.Context, *api.EngineGroup, *r.Topology) error
	Withdraw(context.Context, *api.EngineGroup) (bool, error)
}
type Traffic interface {
	Published(*api.EngineGroup, *r.Target) bool
	Closed(context.Context, *api.EngineGroup, *r.Target, string, func() error) error
	Opened(context.Context, *api.EngineGroup, *r.Target, string) error
	Routed(context.Context, *api.EngineGroup, *r.Target, string) error
}

type Reconciler struct {
	Client    client.Client
	Reader    client.Reader
	Namespace string
	Source    Source
	Observer  Observer
	Engine    r.Driver
	Ops       Operations
	Traffic   Traffic
	Budget    *repairbudget.Ledger
	Recorder  events.EventRecorder
	Enabled   bool
}

const backstop = 30 * time.Second

func (rec *Reconciler) config(ctx context.Context) (r.Config, error) {
	cm := &corev1.ConfigMap{}
	if err := rec.Reader.Get(ctx, client.ObjectKey{Namespace: rec.Namespace, Name: r.ConfigName}, cm); err != nil {
		return r.Config{}, err
	}
	return r.Parse(cm)
}

func (rec *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Namespace != rec.Namespace {
		return ctrl.Result{}, nil
	}
	group := &api.EngineGroup{}
	if err := rec.Reader.Get(ctx, req.NamespacedName, group); err != nil {
		if apierrors.IsNotFound(err) {
			rec.Observer.Forget(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	status := &group.Status
	before := status.DeepCopy()
	if status.Reservation != nil && status.Reservation.Releasing {
		if err := rec.Budget.Release(ctx, group); err != nil {
			return ctrl.Result{}, err
		}
		status.Reservation = nil
		return rec.save(ctx, group, before, "Reconciling", "RepairSlotReleased", time.Second)
	}
	if status.Pending != nil && status.Pending.Kind == r.Withdraw {
		return rec.withdraw(ctx, group, before)
	}
	if group.DeletionTimestamp != nil {
		rec.Observer.Forget(req.NamespacedName)
		return rec.retire(ctx, group, before)
	}
	cfg, err := rec.config(ctx)
	if err != nil {
		rec.Observer.Forget(req.NamespacedName)
		return rec.hold(ctx, group, before, "InvalidConfiguration")
	}
	changed := status.ConfigVersion != "" && status.ConfigVersion != cfg.Version
	status.ConfigVersion = cfg.Version
	if changed && status.Pending == nil {
		status.Confirming = nil
		r.Release(status)
		rec.Observer.Forget(req.NamespacedName)
		return rec.save(ctx, group, before, "Reconciling", "ConfigurationChanged", cfg.ProgressInterval)
	}
	if pending := status.Pending; pending != nil && pending.ConfigVersion != cfg.Version {
		if pending.Kind == r.Resume {
			return rec.hold(ctx, group, before, "ConfigurationChanged")
		}
		// Admitted repairs keep their permit. The original issue bit and deadline survive policy reloads.
		pending.ConfigVersion = cfg.Version
		return rec.save(ctx, group, before, "Reconciling", "RecheckingConfiguration", cfg.ProgressInterval)
	}
	topology, err := rec.Source.Inspect(ctx, group)
	if err != nil {
		rec.Observer.Forget(req.NamespacedName)
		return rec.hold(ctx, group, before, "TopologyUnavailable")
	}
	delay := cfg.ObservationInterval
	if status.Pending != nil || status.Confirming != nil || status.Reservation != nil {
		delay = cfg.ProgressInterval
	}
	obs := rec.Observer.Watch(req.NamespacedName, group.UID, &topology.Target, delay)
	if obs.Snapshot == nil {
		clearObservation(group, "AwaitingObservation")
		if status.Pending != nil && status.Pending.Kind == r.Resume && !time.Now().Before(status.Pending.Deadline.Time) {
			return rec.hold(ctx, group, before, "OfferTimedOut")
		}
		return rec.save(ctx, group, before, "Observing", "AwaitingObservation", delay)
	}
	enabled := rec.Enabled && group.Spec.Mode == api.Recover
	summarize(group, obs.Snapshot, enabled)
	if !enabled {
		if status.Pending != nil || status.Reservation != nil {
			return rec.hold(ctx, group, before, "RecoveryPaused")
		}
		status.Confirming = nil
		reason := "ObserveOnly"
		if group.Spec.Mode == api.Recover {
			reason = "RecoveryDisabled"
		}
		return rec.save(ctx, group, before, "Observing", reason, backstop)
	}
	if !eligible(group, topology, obs.Snapshot) {
		return rec.hold(ctx, group, before, "RecoveryUnsupported")
	}
	if status.RouteID != "" && (status.Pending == nil || status.Pending.Kind == r.Replace) &&
		!rec.Traffic.Published(group, &topology.Target) {
		return rec.hold(ctx, group, before, "RoutingChanged")
	}
	return rec.decide(ctx, group, before, &cfg, topology, obs)
}

func eligible(group *api.EngineGroup, view *r.Topology, snap *r.Snapshot) bool {
	return view.Stable && view.Gated && view.Isolated && view.Target.Recover && view.Target.Model != "" &&
		len(view.Target.Endpoints) == int(group.Spec.Size) && snap != nil &&
		len(snap.Samples) == int(group.Spec.Size) && group.Spec.Size > 1
}

func (rec *Reconciler) hold(ctx context.Context, group *api.EngineGroup, before *api.GroupStatus,
	reason string,
) (ctrl.Result, error) {
	status := &group.Status
	if status.Pending == nil {
		r.Release(status)
		status.Confirming = nil
	} else if status.Pending.Kind == r.Resume {
		r.Retract(status, string(uuid.NewUUID()), time.Now())
	}
	clearObservation(group, reason)
	return rec.save(ctx, group, before, "Blocked", reason, 5*time.Second)
}

func (rec *Reconciler) decide(ctx context.Context, group *api.EngineGroup, before *api.GroupStatus,
	cfg *r.Config, topology *r.Topology, obs r.Observation,
) (ctrl.Result, error) {
	status := &group.Status
	now := time.Now()
	decision := r.Decide(status, obs, cfg, now)
	phase, reason, delay := "Recovering", decision.Step, cfg.ProgressInterval
	if decision.Step == r.Execute || decision.Step == r.Commit {
		if err := rec.armPause(ctx, group, &topology.Owner, cfg); err != nil {
			if errors.Is(err, repairbudget.ErrLost) {
				return rec.hold(ctx, group, before, "ReservationLost")
			}
			return ctrl.Result{}, err
		}
	}
	switch decision.Step {
	case r.Execute, r.Launch:
		return rec.execute(ctx, group, before, cfg, topology, decision.Step)
	case r.Hold:
		if status.Pending != nil && status.Pending.Kind == r.Resume {
			return rec.hold(ctx, group, before, decision.Reason)
		}
		if status.Pending == nil {
			status.Confirming = nil
			r.Release(status)
		}
		phase, reason, delay = "Blocked", decision.Reason, cfg.ObservationInterval
	case r.Ready:
		phase, reason, delay = "Serving", decision.Reason, backstop
	case r.Wait:
		reason = decision.Reason
	case r.Confirm:
		phase, reason = "Confirming", decision.Reason
	case r.StopRepair:
		phase, reason = "Blocked", decision.Reason
	case r.Reserve, r.Drain:
		if status.Reservation != nil {
			uid, err := rec.Budget.Claim(ctx, group, &topology.Owner, cfg.MaxRepairsPerSet)
			switch {
			case errors.Is(err, repairbudget.ErrFull):
				return rec.save(ctx, group, before, "Waiting", "RepairBudgetExhausted", cfg.ObservationInterval)
			case errors.Is(err, repairbudget.ErrLost):
				return rec.hold(ctx, group, before, "ReservationLost")
			case err != nil:
				return ctrl.Result{}, err
			}
			status.Reservation.LeaseUID = uid
		}
		if decision.Step == r.Drain && (status.Excluded != nil || status.Reservation != nil) {
			if err := rec.Budget.Check(ctx, group); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	if err := r.Stage(status, obs, &decision, cfg, string(uuid.NewUUID()), now); err != nil {
		return ctrl.Result{}, err
	}
	if status.Pending != nil && decision.Step != r.Hold && decision.Step != r.Wait {
		reason = status.Pending.Kind
	}
	summarize(group, obs.Snapshot, true)
	return rec.save(ctx, group, before, phase, reason, delay)
}

// Claim first records an unarmed entry. Arm it only after the group has
// persisted the Lease UID, even if all survivors already parked themselves.
func (rec *Reconciler) armPause(ctx context.Context, group *api.EngineGroup, owner *metav1.OwnerReference, cfg *r.Config) error {
	a := group.Status.Pending
	if a == nil || a.Kind != r.Pause || a.Issued {
		return nil
	}
	if _, err := rec.Budget.Claim(ctx, group, owner, cfg.MaxRepairsPerSet); err != nil {
		return err
	}
	return rec.Budget.Check(ctx, group)
}
