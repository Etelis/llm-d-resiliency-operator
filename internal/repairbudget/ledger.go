// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package repairbudget serializes disruption admission for each owning set.
package repairbudget

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "github.com/llm-d/llm-d-resiliency-operator/api/v1alpha1"
)

var (
	ErrFull    = errors.New("set repair budget exhausted")
	ErrLost    = errors.New("unresolved repair reservation")
	ErrChanged = errors.New("repair request changed")
)

const holdersKey = "iro.llm-d.ai/reservations"

type Ledger struct {
	Reader client.Reader
	Writer client.Writer
}

func key(group *api.EngineGroup) client.ObjectKey {
	digest := sha256.Sum256([]byte(group.Spec.Set.UID))
	return client.ObjectKey{Namespace: group.Namespace, Name: fmt.Sprintf("iro-repairs-%x", digest[:16])}
}

type entry struct {
	ID    string `json:"id"`
	Armed bool   `json:"armed,omitempty"`
}

type holders map[types.UID]entry

func read(lease *coordinationv1.Lease, group *api.EngineGroup) (holders, error) {
	owner := metav1.GetControllerOf(lease)
	var entries holders
	if lease.DeletionTimestamp != nil || lease.UID == "" || owner == nil ||
		owner.UID != group.Spec.Set.UID || owner.Name != group.Spec.Set.Name ||
		json.Unmarshal([]byte(lease.Annotations[holdersKey]), &entries) != nil || entries == nil || len(entries) > 32 {
		return nil, ErrLost
	}
	for uid, id := range entries {
		if uid == "" || id.ID == "" {
			return nil, ErrLost
		}
	}
	return entries, nil
}

func (l *Ledger) Check(ctx context.Context, group *api.EngineGroup) error {
	req := group.Status.Reservation
	if req == nil || req.Releasing || req.ID == "" || req.LeaseUID == "" {
		return ErrLost
	}
	lease := &coordinationv1.Lease{}
	if err := l.Reader.Get(ctx, key(group), lease); err != nil {
		return err
	}
	entries, err := read(lease, group)
	if err != nil || lease.UID != req.LeaseUID || entries[group.UID] != (entry{ID: req.ID, Armed: true}) {
		return ErrLost
	}
	return nil
}

// Claim and Release use an uncached list after reading the Lease. The Lease
// resource version serializes different groups across manager handoffs.
func (l *Ledger) Claim(ctx context.Context, group *api.EngineGroup, owner *metav1.OwnerReference, limit int) (types.UID, error) {
	if group.UID == "" || group.Spec.Set.UID == "" || owner == nil ||
		owner.UID != group.Spec.Set.UID || owner.Name != group.Spec.Set.Name ||
		owner.Controller == nil || !*owner.Controller || group.Status.Reservation == nil ||
		group.Status.Reservation.Releasing || group.Status.Reservation.ID == "" || limit < 1 || limit > 32 {
		return "", ErrChanged
	}
	return l.sync(ctx, group, owner, limit)
}

func (l *Ledger) Release(ctx context.Context, group *api.EngineGroup) error {
	if group.Status.Reservation == nil || !group.Status.Reservation.Releasing || group.Status.Reservation.ID == "" {
		return ErrChanged
	}
	_, err := l.sync(ctx, group, nil, 0)
	return err
}

func (l *Ledger) sync(ctx context.Context, group *api.EngineGroup, owner *metav1.OwnerReference, limit int) (types.UID, error) {
	lease := &coordinationv1.Lease{}
	name := key(group)
	err := l.Reader.Get(ctx, name, lease)
	creating := apierrors.IsNotFound(err)
	if err != nil && !creating {
		return "", err
	}
	entries := holders{}
	if creating {
		if limit == 0 {
			return "", nil
		}
		lease.ObjectMeta = metav1.ObjectMeta{
			Name: name.Name, Namespace: name.Namespace, OwnerReferences: []metav1.OwnerReference{*owner},
			Annotations: map[string]string{},
		}
	} else {
		entries, err = read(lease, group)
		if err != nil {
			return "", err
		}
		if limit == 0 && entries[group.UID].ID == "" {
			return lease.UID, nil
		}
	}
	before := maps.Clone(entries)
	live := &api.EngineGroupList{}
	if err := l.Reader.List(ctx, live, client.InNamespace(group.Namespace)); err != nil {
		return "", err
	}
	if limit == 0 {
		if err := release(entries, live, group); err != nil {
			return "", err
		}
	} else if err := claim(entries, live, group, lease.UID, limit); err != nil {
		return "", err
	}
	if maps.Equal(before, entries) {
		return lease.UID, nil
	}
	data, err := json.Marshal(entries)
	if err != nil {
		return "", err
	}
	lease.Annotations[holdersKey] = string(data)
	if creating {
		err = l.Writer.Create(ctx, lease)
	} else {
		err = l.Writer.Update(ctx, lease)
	}
	if err != nil {
		return "", err
	}
	if lease.UID == "" {
		return "", ErrLost
	}
	return lease.UID, nil
}

func release(entries holders, live *api.EngineGroupList, group *api.EngineGroup) error {
	for i := range live.Items {
		current := &live.Items[i]
		if current.UID != group.UID {
			continue
		}
		request := current.Status.Reservation
		if current.ResourceVersion != group.ResourceVersion || request == nil || !request.Releasing ||
			request.ID != entries[group.UID].ID {
			return ErrChanged
		}
		delete(entries, group.UID)
		return nil
	}
	return ErrChanged
}

// A delayed first claim can arrive after retirement. Only an unarmed
// reservation can be discarded without a positive release record.
func claim(entries holders, live *api.EngineGroupList, group *api.EngineGroup, leaseUID types.UID, limit int) error {
	matched := false
	requested := map[types.UID]string{}
	for i := range live.Items {
		current := &live.Items[i]
		if current.Spec.Set != group.Spec.Set {
			continue
		}
		req := current.Status.Reservation
		if current.UID == group.UID {
			if current.Name != group.Name || current.ResourceVersion != group.ResourceVersion || current.DeletionTimestamp != nil ||
				req == nil || req.Releasing || *req != *group.Status.Reservation {
				return ErrChanged
			}
			matched = true
		}
		if req == nil || req.Releasing {
			continue
		}
		requested[current.UID] = req.ID
		if req.LeaseUID != "" && (req.LeaseUID != leaseUID || entries[current.UID].ID != req.ID) {
			return ErrLost
		}
	}
	if !matched {
		return ErrChanged
	}
	for uid, holder := range entries {
		if requested[uid] != holder.ID && !holder.Armed {
			delete(entries, uid)
		}
	}
	req := group.Status.Reservation
	if existing, ok := entries[group.UID]; ok {
		if existing.ID != req.ID {
			return ErrLost
		}
		if req.LeaseUID != "" {
			entries[group.UID] = entry{ID: req.ID, Armed: true}
		}
	} else {
		if len(entries) >= limit {
			return ErrFull
		}
		entries[group.UID] = entry{ID: req.ID}
	}
	return nil
}
