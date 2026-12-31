// Copyright 2026 The llm-d Authors.
// SPDX-License-Identifier: Apache-2.0

// Package v1alpha1 binds a namespace operator's recovery state to each LWS.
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
	scheme.AddKnownTypes(GroupVersion, &LWSRecovery{}, &LWSRecoveryList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

const (
	GrowthPending  = "Pending"
	GrowthAdmitted = "Admitted"
	Observe        = "Observe"
	Recover        = "Recover"
	Finalizer      = "iro.llm-d.ai/retire"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:path=lwsrecoveries,shortName=lwsr,scope=Namespaced
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Set",type=string,priority=1,JSONPath=`.spec.setRef.name`
// +kubebuilder:printcolumn:name="Role",type=string,priority=1,JSONPath=`.spec.role`
// +kubebuilder:printcolumn:name="Replicas",type=integer,JSONPath=`.status.observedReplicas`
// +kubebuilder:printcolumn:name="Serving",type=integer,JSONPath=`.status.availableReplicas`
// +kubebuilder:printcolumn:name="Mode",type=string,JSONPath=`.status.mode`
// +kubebuilder:printcolumn:name="Available",type=string,JSONPath=`.status.conditions[?(@.type=="Available")].status`
// +kubebuilder:printcolumn:name="FullCapacity",type=string,JSONPath=`.status.conditions[?(@.type=="FullCapacity")].status`
// +kubebuilder:printcolumn:name="Blocked",type=string,JSONPath=`.status.conditions[?(@.type=="Blocked")].status`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.status.conditions[?(@.type=="Blocked")].reason`
type LWSRecovery struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              GroupSpec   `json:"spec"`
	Status            GroupStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type LWSRecoveryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []LWSRecovery `json:"items"`
}

type Ref struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:Type=string
	// +kubebuilder:validation:MinLength=1
	UID types.UID `json:"uid"`
}

// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="LWS binding is immutable"
type GroupSpec struct {
	// Set is the owning DisaggregatedSet, or the LWS itself for standalone deployments.
	Set Ref `json:"setRef"`
	LWS Ref `json:"lwsRef"`
	// +kubebuilder:validation:MinLength=1
	Role string `json:"role"`
}

type GroupStatus struct {
	// Mode follows enrollment on the live owner and role.
	// +kubebuilder:validation:Enum=Observe;Recover
	Mode              string `json:"mode,omitempty"`
	ObservedReplicas  int32  `json:"observedReplicas"`
	AvailableReplicas int32  `json:"availableReplicas"`
	// The same ordinal can be reused. A new leader never inherits its predecessor's action.
	// +listType=map
	// +listMapKey=leaderPodUID
	Replicas []ReplicaStatus `json:"replicas,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

type ReplicaBinding struct {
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
}

type Member struct {
	Slot         int32  `json:"slot"`
	Pod          Ref    `json:"pod"`
	Address      string `json:"address,omitempty"`
	ContainerID  string `json:"containerID"`
	RestartCount int32  `json:"restartCount,omitempty"`
	// Port is zero for participants that do not serve traffic.
	Port int32 `json:"port,omitempty"`
}

type Action struct {
	ID string `json:"id"`
	// +kubebuilder:validation:Enum=Command;Publish;Replace;Withdraw
	Kind      string           `json:"kind"`
	StartedAt metav1.MicroTime `json:"startedAt"`
	Deadline  metav1.MicroTime `json:"deadline"`
	Issued    bool             `json:"issued,omitempty"`
	// Payload is the selected engine's immutable JSON command.
	// +kubebuilder:validation:MaxLength=8192
	Payload         string       `json:"payload,omitempty"`
	Removing        int32        `json:"removing,omitempty"`
	Joining         []Member     `json:"joining,omitempty"`
	Disruptive      bool         `json:"disruptive,omitempty"`
	EvictionRetryAt *metav1.Time `json:"evictionRetryAt,omitempty"`
}

type Retirement struct {
	// ID authorizes only the compensating close of the recorded route.
	ID string `json:"id"`
	// IsolatedPodUIDs records independently verified exits or isolation of original participants.
	// +listType=set
	// +kubebuilder:validation:MaxItems=257
	IsolatedPodUIDs []types.UID `json:"isolatedPodUIDs,omitempty"`
}

// ReplicaStatus is the independent recovery checkpoint for one LWS leader and its workers.
type ReplicaStatus struct {
	ReplicaBinding `json:",inline"`
	Faulted        []int32  `json:"faulted,omitempty"`
	Unknown        []int32  `json:"unknown,omitempty"`
	Admitted       []Member `json:"admitted,omitempty"`
	Excluded       *Member  `json:"excluded,omitempty"`
	Engine         string   `json:"engine,omitempty"`
	Model          string   `json:"model,omitempty"`
	// +kubebuilder:validation:MaxLength=8192
	EngineState string `json:"engineState,omitempty"`
	Version     int32  `json:"version,omitempty"`
	// +kubebuilder:validation:Enum=Pending;Admitted
	GrowthClaim       string            `json:"growthClaim,omitempty"`
	Pending           *Action           `json:"pendingAction,omitempty"`
	DiagnosisDeadline *metav1.MicroTime `json:"diagnosisDeadline,omitempty"`
	IncidentDeadline  *metav1.MicroTime `json:"incidentDeadline,omitempty"`
	// +kubebuilder:validation:Minimum=0
	AttemptsRemaining int32             `json:"attemptsRemaining,omitempty"`
	VerifiedAt        *metav1.MicroTime `json:"verifiedAt,omitempty"`
	Retirement        *Retirement       `json:"retirement,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
