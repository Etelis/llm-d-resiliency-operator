// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

package discovery

import (
	"context"
	"errors"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	ctrl "sigs.k8s.io/controller-runtime"
	crbuilder "sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

const (
	BindingLabel = "iro.llm-d.ai/lws"
	OwnerLabel   = "iro.llm-d.ai/set"
)

type Reconciler struct {
	Source
	Client client.Client
}

func (rec *Reconciler) Setup(mgr ctrl.Manager, parents bool) error {
	builder := ctrl.NewControllerManagedBy(mgr).Named("iro-discovery").For(Set()).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(rec.leader)).
		Owns(&api.EngineGroup{}, crbuilder.WithPredicates(predicate.GenerationChangedPredicate{}))
	if parents {
		builder = builder.Watches(Parent(), handler.EnqueueRequestsFromMapFunc(rec.children))
	}
	return builder.Complete(rec)
}

func (rec *Reconciler) leader(_ context.Context, obj client.Object) []reconcile.Request {
	labels := obj.GetLabels()
	if obj.GetNamespace() != rec.Namespace || labels[IndexLabel] != "0" || labels[SetLabel] == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: rec.Namespace, Name: labels[SetLabel]}}}
}

func (rec *Reconciler) children(ctx context.Context, obj client.Object) []reconcile.Request {
	sets := Sets()
	if err := rec.Client.List(ctx, sets, client.InNamespace(rec.Namespace),
		client.MatchingLabels{ParentLabel: obj.GetName()}); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list child sets")
		return nil
	}
	keys := make([]reconcile.Request, len(sets.Items))
	for i := range sets.Items {
		keys[i].NamespacedName = client.ObjectKeyFromObject(&sets.Items[i])
	}
	return keys
}

func (rec *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if req.Namespace != rec.Namespace {
		return ctrl.Result{}, nil
	}
	set := Set()
	err := rec.Reader.Get(ctx, req.NamespacedName, set)
	if err != nil && !apierrors.IsNotFound(err) {
		return ctrl.Result{}, err
	}
	groups := &api.EngineGroupList{}
	if err := rec.Reader.List(ctx, groups, client.InNamespace(rec.Namespace),
		client.MatchingLabels{BindingLabel: req.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if err != nil || set.GetDeletionTimestamp() != nil {
		return ctrl.Result{}, rec.retire(ctx, groups, nil, true)
	}
	scope, err := rec.resolve(ctx, set)
	if errors.Is(err, ErrUnmanaged) {
		return ctrl.Result{}, rec.retire(ctx, groups, set, true)
	}
	if errors.Is(err, ErrChanging) || apierrors.IsNotFound(err) {
		return ctrl.Result{RequeueAfter: 15 * time.Second}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := rec.retire(ctx, groups, set, false); err != nil {
		return ctrl.Result{}, err
	}
	var leaders corev1.PodList
	if err := rec.Client.List(ctx, &leaders, client.InNamespace(rec.Namespace), client.MatchingLabels{
		SetLabel: req.Name, IndexLabel: "0",
	}); err != nil {
		return ctrl.Result{}, err
	}
	var errs []error
	for i := range leaders.Items {
		err := rec.bind(ctx, set, &scope, groups, &leaders.Items[i])
		if err != nil && !errors.Is(err, ErrChanging) && !apierrors.IsNotFound(err) && !apierrors.IsAlreadyExists(err) {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: time.Minute}, nil
}

func (rec *Reconciler) bind(ctx context.Context, set *unstructured.Unstructured, scope *binding,
	groups *api.EngineGroupList, cached *corev1.Pod,
) error {
	if !IsLeader(cached) {
		return nil
	}
	pod := &corev1.Pod{}
	if err := rec.Reader.Get(ctx, client.ObjectKeyFromObject(cached), pod); err != nil {
		return err
	}
	if pod.UID != cached.UID {
		return ErrChanging
	}
	spec, err := rec.spec(ctx, set, pod, scope)
	if err != nil {
		return err
	}
	name := Name(spec.LWS, Ref(pod))
	for i := range groups.Items {
		prior := &groups.Items[i]
		if prior.Spec.LWS.Name != set.GetName() {
			continue
		}
		if prior.Name == name {
			if prior.DeletionTimestamp != nil || !owns(prior, SetGVK.Kind, SetVersion, spec.LWS) {
				return ErrChanging
			}
			if prior.Spec.Mode == spec.Mode {
				return nil
			}
			prior.Spec.Mode = spec.Mode
			if prior.Spec != spec {
				return ErrChanging
			}
			return rec.Client.Update(ctx, prior)
		}
		if prior.Spec.LeaderPodName == pod.Name || prior.Spec.GroupKey == spec.GroupKey {
			return ErrChanging
		}
	}
	eg := &api.EngineGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: rec.Namespace, Finalizers: []string{api.Finalizer},
			Labels:          map[string]string{BindingLabel: set.GetName(), OwnerLabel: scope.owner.Name},
			OwnerReferences: []metav1.OwnerReference{owner(set)},
		},
		Spec: spec,
	}
	return rec.Client.Create(ctx, eg)
}

// Use observed leader identities, including during /scale changes. A delayed
// delete must never retire a successor that reused a name.
func (rec *Reconciler) retire(ctx context.Context, groups *api.EngineGroupList, set *unstructured.Unstructured, all bool) error {
	for i := range groups.Items {
		g := &groups.Items[i]
		spec := &g.Spec
		if g.DeletionTimestamp != nil || spec.LWS.Name != g.Labels[BindingLabel] || !owns(g, SetGVK.Kind, SetVersion, spec.LWS) ||
			g.Name != Name(spec.LWS, api.Ref{UID: spec.LeaderPodUID}) {
			continue
		}
		// Losing enrollment suspends an active checkpoint until the leader leaves.
		if set != nil && set.GetDeletionTimestamp() == nil && spec.LWS == Ref(set) && (!all || checkpointed(&g.Status)) {
			leader := &corev1.Pod{}
			err := rec.Reader.Get(ctx, client.ObjectKey{Namespace: g.Namespace, Name: spec.LeaderPodName}, leader)
			if err != nil && !apierrors.IsNotFound(err) {
				return err
			}
			if err == nil && leader.UID == spec.LeaderPodUID && leader.DeletionTimestamp == nil {
				continue
			}
		}
		err := rec.Client.Delete(ctx, g, client.Preconditions{UID: &g.UID, ResourceVersion: &g.ResourceVersion})
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func checkpointed(status *api.GroupStatus) bool {
	return status.Pending != nil || len(status.Admitted) != 0 || status.DrainID != "" ||
		status.RouteID != "" || status.Reservation != nil
}

func (src *Source) Affected(ctx context.Context, reader client.Reader, obj client.Object) []reconcile.Request {
	labels := client.MatchingLabels{}
	switch item := obj.(type) {
	case *corev1.Pod:
		if item.Labels[SetLabel] == "" || item.Labels[KeyLabel] == "" {
			return nil
		}
		labels[BindingLabel] = item.Labels[SetLabel]
	case *unstructured.Unstructured:
		if item.GroupVersionKind() == ParentGVK {
			labels[OwnerLabel] = item.GetName()
		} else {
			labels[BindingLabel] = item.GetName()
		}
	}
	groups := &api.EngineGroupList{}
	if err := reader.List(ctx, groups, client.InNamespace(src.Namespace), labels); err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "list affected groups")
		return nil
	}
	result := make([]reconcile.Request, 0, len(groups.Items))
	for i := range groups.Items {
		group := &groups.Items[i]
		if _, ok := obj.(*corev1.Pod); ok && group.Spec.GroupKey != obj.GetLabels()[KeyLabel] {
			continue
		}
		result = append(result, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(group)})
	}
	return result
}
