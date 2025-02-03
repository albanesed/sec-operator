package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name="Ready",type=boolean,JSONPath=`.status.ready`
// +kubebuilder:printcolumn:name="Matches",type=integer,JSONPath=`.status.totalMatches`

// CorrelationRule defines a correlation rule that matches events and triggers actions.
type CorrelationRule struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   CorrelationRuleSpec   `json:"spec,omitempty"`
	Status CorrelationRuleStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// CorrelationRuleList contains a list of CorrelationRule.
type CorrelationRuleList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []CorrelationRule `json:"items"`
}

// CorrelationRuleSpec defines the desired state of a CorrelationRule.
type CorrelationRuleSpec struct {
	Type         string `json:"type"` // Single, SingleWithSuppress, PairWithWindow, Threshold
	SourceFilter string `json:"sourceFilter,omitempty"`

	// CorrelateBy lists the event fields used to build the correlation key.
	CorrelateBy []string          `json:"correlateBy,omitempty"`
	MatchFields map[string]string `json:"matchFields,omitempty"`

	// OpenMatch / CloseMatch identify the open and close events (PairWithWindow only).
	OpenMatch  map[string]string `json:"openMatch,omitempty"`
	CloseMatch map[string]string `json:"closeMatch,omitempty"`

	// Window is the time window (e.g. "5m"). Used by PairWithWindow and Threshold.
	Window      string `json:"window,omitempty"`
	SuppressFor string `json:"suppressFor,omitempty"` // e.g. "10m", SingleWithSuppress only

	// Threshold is the count that must be reached. Pointer so we can distinguish 0 from unset.
	Threshold *int `json:"threshold,omitempty"`

	Actions []ActionSpec `json:"actions"`
}

type ActionSpec struct {
	Type     string `json:"type"` // "webhook" or "k8s-event"
	URL      string `json:"url,omitempty"`
	Template string `json:"template,omitempty"` // Go text/template, rendered with the trigger event
}

type CorrelationRuleStatus struct {
	Ready         bool   `json:"ready"`
	LastMatchTime string `json:"lastMatchTime,omitempty"` // RFC3339
	TotalMatches  int64  `json:"totalMatches"`
	Message       string `json:"message,omitempty"`
}
