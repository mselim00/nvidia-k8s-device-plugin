package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=dr
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
type DeviceRepair struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   DeviceRepairSpec   `json:"spec,omitempty"`
	Status DeviceRepairStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type DeviceRepairList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []DeviceRepair `json:"items"`
}

type DeviceRepairSpec struct {
	// +kubebuilder:validation:Required
	DeviceType string `json:"deviceType"`

	// +kubebuilder:validation:Required
	DeviceID string `json:"deviceID"`
}

type DeviceRepairPhase string

const (
	DeviceRepairPending   DeviceRepairPhase = "Pending"
	DeviceRepairSucceeded DeviceRepairPhase = "Succeeded"
	DeviceRepairFailed    DeviceRepairPhase = "Failed"
)

type DeviceRepairStatus struct {
	// Phase is the repair status
	// +kubebuilder:validation:Enum=Succeeded;Failed;Pending
	Phase DeviceRepairPhase `json:"phase,omitempty"`
}
