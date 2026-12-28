/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// EDIT THIS FILE!  THIS IS SCAFFOLDING FOR YOU TO OWN!
// NOTE: json tags are required.  Any new fields you add must have json tags for the fields to be serialized.

// FlinkCDCSpec defines the desired state of FlinkCDC.
type FlinkCDCSpec struct {
	// INSERT ADDITIONAL SPEC FIELDS - desired state of cluster
	// Important: Run "make" to regenerate code after modifying this file

	// Foo is an example field of FlinkCDC. Edit flinkcdc_types.go to remove/update
	Foo string `json:"foo,omitempty"`
}

// FlinkCDCStatus defines the observed state of FlinkCDC.
type FlinkCDCStatus struct {
	// INSERT ADDITIONAL STATUS FIELD - define observed state of cluster
	// Important: Run "make" to regenerate code after modifying this file
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status

// FlinkCDC is the Schema for the flinkcdcs API.
type FlinkCDC struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   FlinkCDCSpec   `json:"spec,omitempty"`
	Status FlinkCDCStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// FlinkCDCList contains a list of FlinkCDC.
type FlinkCDCList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []FlinkCDC `json:"items"`
}

func init() {
	SchemeBuilder.Register(&FlinkCDC{}, &FlinkCDCList{})
}
