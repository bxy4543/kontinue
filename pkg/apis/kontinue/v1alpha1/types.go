// Package v1alpha1 defines background Carrier pool policy.
// +kubebuilder:object:generate=true
// +groupName=kontinue.sh
package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var GroupVersion = schema.GroupVersion{Group: "kontinue.sh", Version: "v1alpha1"}

func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion, &SandboxPool{}, &SandboxPoolList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:printcolumn:name="Target",type=integer,JSONPath=".spec.targetIdlePerNode"
// SandboxPool overrides background refill for the shared default Carrier tier.
type SandboxPool struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              SandboxPoolSpec `json:"spec"`
}

type SandboxPoolSpec struct {
	// NodeSelector matches all specified node labels. Empty matches all workers.
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// TargetIdlePerNode includes burst capacity. Zero disables background refill.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	TargetIdlePerNode int32 `json:"targetIdlePerNode"`
}

// +kubebuilder:object:root=true
type SandboxPoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SandboxPool `json:"items"`
}
