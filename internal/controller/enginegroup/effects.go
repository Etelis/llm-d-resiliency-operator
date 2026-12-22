// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package enginegroup

import (
	"context"
	"errors"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/util/uuid"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
	r "github.com/llm-d/llm-d-resiliency-operator/internal/recovery"
)

var errStale = errors.New("recovery inputs changed")

// A watch only wakes the controller. Check live policy, membership, the
// growth claim and the exact status version before every effect.
func (rec *Reconciler) fence(ctx context.Context, group *api.EngineGroup, cfg *r.Config, expected *r.Topology) error {
	if !rec.Enabled || !expected.Target.Recover || group.Status.Pending == nil ||
		!time.Now().Before(group.Status.Pending.Deadline.Time) || group.DeletionTimestamp != nil {
		return errStale
	}
	current, err := rec.config(ctx)
	if err != nil {
		return err
	}
	if current != *cfg {
		return errStale
	}
	live, err := rec.Source.Inspect(ctx, group)
	if err != nil {
		return err
	}
	if !live.Stable || !live.Isolated || !live.Gated || !live.Target.Same(&expected.Target) ||
		!slices.Equal(live.Target.Endpoints, expected.Target.Endpoints) || live.Owner.UID != group.Spec.Set.UID {
		return errStale
	}
	kind := group.Status.Pending.Kind
	if (kind == r.ScaleUp || kind == r.Drain && group.Status.Excluded != nil) && group.Status.GrowthClaim != api.GrowthAdmitted {
		return errStale
	}
	actual := &api.EngineGroup{}
	if err := rec.Reader.Get(ctx, client.ObjectKeyFromObject(group), actual); err != nil {
		return err
	}
	if actual.UID != group.UID || actual.ResourceVersion != group.ResourceVersion || actual.DeletionTimestamp != nil {
		return errStale
	}
	return ctx.Err()
}

type attempt struct {
	group *api.EngineGroup
	cfg   *r.Config
	view  *r.Topology
	step  string
}

func (rec *Reconciler) refresh(ctx context.Context, run *attempt) (*r.Snapshot, error) {
	started := time.Now()
	snapshot := rec.Engine.Observe(ctx, &run.view.Target)
	obs := r.Observation{
		Snapshot: snapshot, Started: started, Since: started,
		Published: run.group.Status.RouteID != "" && rec.Traffic.Published(run.group, &run.view.Target),
	}
	if !eligible(run.group, run.view, snapshot) || r.Decide(&run.group.Status, obs, run.cfg, time.Now()).Step != run.step {
		return nil, errStale
	}
	return snapshot, rec.fence(ctx, run.group, run.cfg, run.view)
}

func (rec *Reconciler) execute(ctx context.Context, group *api.EngineGroup, before *api.GroupStatus,
	cfg *r.Config, view *r.Topology, step string,
) (ctrl.Result, error) {
	action := group.Status.Pending
	if action == nil || action.ID == "" {
		return ctrl.Result{}, r.ErrCheckpoint
	}
	bounded, cancel := context.WithDeadline(ctx, action.Deadline.Time)
	defer cancel()
	run := &attempt{group: group, cfg: cfg, view: view, step: step}
	switch action.Kind {
	case r.Drain, r.Resume, r.Verify, r.Bootstrap:
		if action.Kind == r.Verify && group.Status.DrainID != action.ID {
			break
		}
		// Recheck before writing a route. Read-only drain checks can go
		// straight to proof and use the fresh sample after it.
		snapshot, err := rec.refresh(bounded, run)
		if err != nil {
			return retry(cfg, err)
		}
		if action.Kind == r.Drain && group.Status.Excluded != nil && !action.Issued {
			// A release racing the first close must lose the same status CAS.
			action.Issued = true
			summarize(group, snapshot, true)
			if _, err := rec.save(ctx, group, before, false, r.Drain, cfg.ProgressInterval); err != nil {
				return ctrl.Result{}, err
			}
			if err := rec.fence(bounded, group, cfg, view); err != nil {
				return retry(cfg, err)
			}
		}
		done, err := rec.Ops.Route(bounded, group, view, false)
		if err != nil || !done {
			return retry(cfg, err)
		}
		if action.Kind == r.Resume {
			if err := rec.Traffic.Opened(bounded, group, &view.Target, action.ID); err != nil {
				return rec.save(ctx, group, before, false, "WaitingForGates", cfg.ProgressInterval)
			}
			if err := rec.fence(bounded, group, cfg, view); err != nil {
				return retry(cfg, err)
			}
			done, err = rec.Ops.Route(bounded, group, view, true)
			if err != nil || !done {
				return retry(cfg, err)
			}
		}
	case r.Replace, r.Pause, r.ScaleDown, r.ScaleUp:
	default:
		return ctrl.Result{}, r.ErrCheckpoint
	}
	if reason := rec.prove(bounded, run); reason != "" {
		return rec.save(ctx, group, before, false, reason, cfg.ProgressInterval)
	}
	// Probes may take seconds. Never use pre-probe engine state as authority.
	snapshot, err := rec.refresh(bounded, run)
	if err != nil {
		return retry(cfg, err)
	}
	switch action.Kind {
	case r.Bootstrap:
		return retry(cfg, rec.Engine.Launch(bounded, &view.Target, &group.Status))
	case r.Replace:
		return retry(cfg, client.IgnoreNotFound(rec.Ops.Replace(bounded, group, view)))
	case r.Pause, r.ScaleUp, r.ScaleDown:
		return rec.command(ctx, bounded, run, before)
	}
	if err := r.Finish(&group.Status, snapshot, cfg, string(uuid.NewUUID()), time.Now()); err != nil {
		return ctrl.Result{}, err
	}
	summarize(group, snapshot, true)
	reason := "ServiceVerified"
	if group.Status.Pending != nil {
		reason = group.Status.Pending.Kind
	}
	return rec.save(ctx, group, before, false, reason, cfg.ProgressInterval)
}

func retry(cfg *r.Config, err error) (ctrl.Result, error) {
	if err == nil || errors.Is(err, errStale) || errors.Is(err, context.DeadlineExceeded) {
		return ctrl.Result{RequeueAfter: cfg.ProgressInterval}, nil
	}
	return ctrl.Result{}, err
}

func (rec *Reconciler) prove(ctx context.Context, run *attempt) string {
	group, target := run.group, &run.view.Target
	status := &group.Status
	action := status.Pending
	id := status.DrainID
	switch action.Kind {
	case r.Resume, r.Replace:
		offer := action.ID
		if action.Kind == r.Replace {
			offer = status.RouteID
		}
		if err := rec.Traffic.Routed(ctx, group, target, offer); err != nil {
			return "AwaitingRoutedDecode"
		}
		return ""
	case r.Drain:
		id = action.ID
	}
	peers := status.Admitted
	if status.Excluded == nil && (action.Kind == r.Drain || action.Kind == r.Pause || action.Kind == r.ScaleDown) {
		peers = r.Survivors(status)
		if len(peers) == 0 {
			return "FaultChanged"
		}
	}
	idle := func() error {
		if action.Kind == r.Bootstrap {
			return nil
		}
		return rec.Engine.Idle(ctx, target, peers)
	}
	if err := rec.Traffic.Closed(ctx, group, target, id, idle); err != nil {
		return "AwaitingDrain"
	}
	if action.Kind == r.Verify {
		if err := rec.Engine.Verify(ctx, target, status.Admitted); err != nil {
			return "AwaitingDirectDecode"
		}
	}
	return ""
}

// The action deadline bounds engine calls. A known-unsent command can
// still be cleared by its original issuer under the status resource version.
func (rec *Reconciler) command(ctx, bounded context.Context, run *attempt,
	before *api.GroupStatus,
) (ctrl.Result, error) {
	group := run.group
	cfg := run.cfg
	status := &group.Status
	if run.step == r.Launch {
		if err := rec.Engine.Launch(bounded, &run.view.Target, status); err != nil {
			return rec.save(ctx, group, before, false, "LaunchUnconfirmed", cfg.ProgressInterval)
		}
		return retry(cfg, nil)
	}
	if status.Pending.Issued || run.step != r.Execute {
		return ctrl.Result{}, r.ErrCheckpoint
	}
	status.Pending.Issued = true
	if _, err := rec.save(ctx, group, before, false, "CommandIssued", cfg.ProgressInterval); err != nil {
		return ctrl.Result{}, err
	}
	if err := rec.fence(bounded, group, cfg, run.view); err != nil {
		// The issuer can positively record that nothing was sent, under its own RV.
		prior := group.Status.DeepCopy()
		group.Status.Pending.Issued = false
		return rec.save(ctx, group, prior, false, "DispatchDeferred", cfg.ProgressInterval)
	}
	// Only the winner of the issued status CAS can send. A dropped response,
	// including a lost CAS acknowledgement, is resolved by observation.
	if err := rec.Engine.Dispatch(bounded, &run.view.Target, &group.Status); err != nil {
		return rec.save(ctx, group, group.Status.DeepCopy(), false, "CommandUnconfirmed", cfg.ProgressInterval)
	}
	return retry(cfg, nil)
}
