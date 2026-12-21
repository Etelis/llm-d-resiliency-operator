// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package v1alpha1 defines the namespace operator's recovery checkpoint.
// +kubebuilder:object:generate=true
// +groupName=iro.llm-d.ai
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
)

var GroupVersion = schema.GroupVersion{Group: "iro.llm-d.ai", Version: "v1alpha1"}

func AddToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion, &EngineGroup{}, &EngineGroupList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

const (
	Observe   = "Observe"
	Recover   = "Recover"
	Finalizer = "iro.llm-d.ai/retire"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:shortName=eg,scope=Namespaced
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Set",type=string,JSONPath=`.spec.setRef.name`
// +kubebuilder:printcolumn:name="Role",type=string,JSONPath=`.spec.role`
// +kubebuilder:printcolumn:name="LWS",type=string,JSONPath=`.spec.lwsRef.name`
// +kubebuilder:printcolumn:name="Index",type=string,JSONPath=`.spec.groupIndex`
// +kubebuilder:printcolumn:name="Mode",type=string,JSONPath=`.spec.mode`
// +kubebuilder:printcolumn:name="Health",type=string,JSONPath=`.status.health`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Action",type=string,JSONPath=`.status.pendingAction.kind`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.reason`
type EngineGroup struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              GroupSpec   `json:"spec"`
	Status            GroupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type EngineGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EngineGroup `json:"items"`
}

type Ref struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MinLength=1
	UID types.UID `json:"uid"`
}

// +kubebuilder:validation:XValidation:rule="self.setRef == oldSelf.setRef && self.lwsRef == oldSelf.lwsRef",message="Set identity is immutable"
// +kubebuilder:validation:XValidation:rule="self.leaderPodUID == oldSelf.leaderPodUID && self.leaderPodName == oldSelf.leaderPodName",message="Leader identity is immutable"
// +kubebuilder:validation:XValidation:rule="self.groupKey == oldSelf.groupKey && self.groupIndex == oldSelf.groupIndex",message="Group identity is immutable"
// +kubebuilder:validation:XValidation:rule="self.revision == oldSelf.revision && self.size == oldSelf.size && self.role == oldSelf.role && self.engine == oldSelf.engine && self.model == oldSelf.model",message="Layout is immutable"
//
//nolint:lll // Each CRD transition rule occupies a single marker.
type GroupSpec struct {
	// Set is the owning DisaggregatedSet, or the LWS itself for standalone deployments.
	Set Ref `json:"setRef"`
	LWS Ref `json:"lwsRef"`
	// Ordinal LWS groups use an integer. Hash groups use their group key.
	GroupIndex intstr.IntOrString `json:"groupIndex"`
	// +kubebuilder:validation:MinLength=1
	GroupKey string `json:"groupKey"`
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MinLength=1
	LeaderPodUID types.UID `json:"leaderPodUID"`
	// +kubebuilder:validation:MinLength=1
	LeaderPodName string `json:"leaderPodName"`
	// +kubebuilder:validation:MinLength=1
	Revision string `json:"revision"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	Size int32 `json:"size"`
	// +kubebuilder:validation:MinLength=1
	Role string `json:"role"`
	// +kubebuilder:validation:Enum=vllm
	Engine string `json:"engine"`
	// +kubebuilder:validation:MaxLength=256
	Model string `json:"model"`
	// +kubebuilder:validation:Enum=Observe;Recover
	Mode string `json:"mode"`
}

type Member struct {
	Slot         int32  `json:"slot"`
	Pod          Ref    `json:"pod"`
	Address      string `json:"address,omitempty"`
	ContainerID  string `json:"containerID"`
	RestartCount int32  `json:"restartCount,omitempty"`
	Instance     string `json:"instance,omitempty"`
}

type Fault struct {
	Member Member           `json:"member"`
	Since  metav1.MicroTime `json:"since"`
}

type Reservation struct {
	Releasing bool      `json:"releasing,omitempty"`
	ID        string    `json:"id"`
	LeaseUID  types.UID `json:"leaseUID,omitempty"`
}

type Action struct {
	OfferID string `json:"offerID,omitempty"`
	ID      string `json:"id"`
	// +kubebuilder:validation:Enum=Bootstrap;Drain;Pause;ScaleDown;Verify;Resume;Replace;ScaleUp;Withdraw
	Kind          string           `json:"kind"`
	ConfigVersion string           `json:"configVersion"`
	StartedAt     metav1.MicroTime `json:"startedAt"`
	Deadline      metav1.MicroTime `json:"deadline"`
	Target        []Member         `json:"target"`
	Participants  []int32          `json:"participants,omitempty"`
	// Issued is written before non-repeatable dispatch. An ambiguous send requires evidence.
	Issued    bool    `json:"issued,omitempty"`
	Completed []int32 `json:"completed,omitempty"`
}

type GroupStatus struct {
	ObservedGeneration int64        `json:"observedGeneration,omitempty"`
	ConfigVersion      string       `json:"configVersion,omitempty"`
	Health             string       `json:"health,omitempty"`
	Phase              string       `json:"phase,omitempty"`
	Reason             string       `json:"reason,omitempty"`
	Members            []int32      `json:"members,omitempty"`
	Faulted            []int32      `json:"faulted,omitempty"`
	Unknown            []int32      `json:"unknown,omitempty"`
	Admitted           []Member     `json:"admitted,omitempty"`
	Excluded           *Member      `json:"excluded,omitempty"`
	Confirming         *Fault       `json:"confirming,omitempty"`
	Reservation        *Reservation `json:"reservation,omitempty"`
	Pending            *Action      `json:"pendingAction,omitempty"`
	LastCommandID      string       `json:"lastCommandID,omitempty"`
	DrainID            string       `json:"drainID,omitempty"`
	// RouteID identifies the last verified admission of the current members.
	RouteID string `json:"routeID,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
