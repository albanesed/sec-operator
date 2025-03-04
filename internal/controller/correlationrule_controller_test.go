package controller

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	secv1alpha1 "github.com/secoperator/sec-operator/api/v1alpha1"
	"github.com/secoperator/sec-operator/internal/engine"
)

func newTestScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = secv1alpha1.AddToScheme(s)
	return s
}

func intPtr(v int) *int { return &v }

type testEnv struct {
	client     client.Client
	eng        *engine.Engine
	clock      *engine.FakeClock
	reconciler *CorrelationRuleReconciler
}

func setupTest(t *testing.T, objs ...client.Object) *testEnv {
	t.Helper()

	scheme := newTestScheme()
	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objs...).
		WithStatusSubresource(objs...).
		Build()

	eng := engine.NewEngine(nil)
	t.Cleanup(func() { eng.Stop() })

	clock := engine.NewFakeClock(time.Now())
	r := NewCorrelationRuleReconciler(c, scheme, eng, clock)

	return &testEnv{client: c, eng: eng, clock: clock, reconciler: r}
}

func reconcileFor(t *testing.T, r *CorrelationRuleReconciler, namespace, name string) (ctrl.Result, error) {
	t.Helper()
	return r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: name, Namespace: namespace},
	})
}

func TestReconcile_CreatesSingleRule(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "test-rule", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:         "Single",
			SourceFilter: "kubernetes-events",
			MatchFields:  map[string]string{"reason": "BackOff"},
			Actions:      []secv1alpha1.ActionSpec{{Type: "webhook", URL: "http://example.com", Template: "test"}},
		},
	}

	env := setupTest(t, cr)
	_, err := reconcileFor(t, env.reconciler, "default", "test-rule")
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}

	if env.eng.RuleCount() != 1 {
		t.Errorf("expected 1 rule in engine, got %d", env.eng.RuleCount())
	}

	var updated secv1alpha1.CorrelationRule
	if err := env.client.Get(context.Background(), types.NamespacedName{Name: "test-rule", Namespace: "default"}, &updated); err != nil {
		t.Fatalf("failed to get updated CR: %v", err)
	}
	if !updated.Status.Ready {
		t.Errorf("expected status.ready=true, got false; message=%q", updated.Status.Message)
	}
}

func TestReconcile_UpdatesExistingRule(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "test-rule", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:         "Single",
			SourceFilter: "kubernetes-events",
			MatchFields:  map[string]string{"reason": "BackOff"},
			Actions:      []secv1alpha1.ActionSpec{{Type: "webhook", URL: "http://example.com", Template: "v1"}},
		},
	}

	env := setupTest(t, cr)

	if _, err := reconcileFor(t, env.reconciler, "default", "test-rule"); err != nil {
		t.Fatalf("first Reconcile failed: %v", err)
	}
	if env.eng.RuleCount() != 1 {
		t.Fatalf("expected 1 rule after first reconcile, got %d", env.eng.RuleCount())
	}

	// second reconcile — AddRule replaces the existing one
	if _, err := reconcileFor(t, env.reconciler, "default", "test-rule"); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	if env.eng.RuleCount() != 1 {
		t.Errorf("expected 1 rule after update, got %d", env.eng.RuleCount())
	}
}

func TestReconcile_RemovesRuleOnDeletion(t *testing.T) {
	env := setupTest(t)

	config := engine.RuleConfig{
		Name:    "default/test-rule",
		Type:    "Single",
		Params:  map[string]any{"matchFields": map[string]string{"reason": "BackOff"}},
		Actions: []engine.Action{{Type: "webhook"}},
	}
	env.eng.AddRule(config, engine.NewSingleProcessor(config))
	if env.eng.RuleCount() != 1 {
		t.Fatalf("expected 1 rule before reconcile, got %d", env.eng.RuleCount())
	}

	_, err := reconcileFor(t, env.reconciler, "default", "test-rule")
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if env.eng.RuleCount() != 0 {
		t.Errorf("expected 0 rules after deletion, got %d", env.eng.RuleCount())
	}
}

func TestReconcile_InvalidType_SetsStatusNotReady(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-rule", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:    "InvalidType",
			Actions: []secv1alpha1.ActionSpec{{Type: "webhook", URL: "http://example.com"}},
		},
	}

	env := setupTest(t, cr)
	_, _ = reconcileFor(t, env.reconciler, "default", "bad-rule")

	if env.eng.RuleCount() != 0 {
		t.Errorf("expected 0 rules for invalid type, got %d", env.eng.RuleCount())
	}

	var updated secv1alpha1.CorrelationRule
	if err := env.client.Get(context.Background(), types.NamespacedName{Name: "bad-rule", Namespace: "default"}, &updated); err != nil {
		t.Fatalf("failed to get updated CR: %v", err)
	}
	if updated.Status.Ready {
		t.Error("expected status.ready=false for invalid type")
	}
	if updated.Status.Message == "" {
		t.Error("expected non-empty error message in status")
	}
}

func TestReconcile_ThresholdRule(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "threshold-rule", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:        "Threshold",
			MatchFields: map[string]string{"reason": "Started"},
			CorrelateBy: []string{"involvedObject.name"},
			Window:      "15m",
			Threshold:   intPtr(5),
			Actions:     []secv1alpha1.ActionSpec{{Type: "webhook", URL: "http://example.com", Template: "test"}},
		},
	}

	env := setupTest(t, cr)
	_, err := reconcileFor(t, env.reconciler, "default", "threshold-rule")
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if env.eng.RuleCount() != 1 {
		t.Errorf("expected 1 rule, got %d", env.eng.RuleCount())
	}
}

func TestReconcile_PairWithWindowRule(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "pair-rule", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:        "PairWithWindow",
			CorrelateBy: []string{"involvedObject.name"},
			OpenMatch:   map[string]string{"reason": "FailedCreate"},
			CloseMatch:  map[string]string{"reason": "ScalingReplicaSet"},
			Window:      "5m",
			Actions:     []secv1alpha1.ActionSpec{{Type: "webhook", URL: "http://example.com", Template: "test"}},
		},
	}

	env := setupTest(t, cr)
	_, err := reconcileFor(t, env.reconciler, "default", "pair-rule")
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if env.eng.RuleCount() != 1 {
		t.Errorf("expected 1 rule, got %d", env.eng.RuleCount())
	}
}

func TestReconcile_SingleWithSuppressRule(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "suppress-rule", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:        "SingleWithSuppress",
			MatchFields: map[string]string{"reason": "BackOff"},
			CorrelateBy: []string{"involvedObject.name"},
			SuppressFor: "10m",
			Actions:     []secv1alpha1.ActionSpec{{Type: "webhook", URL: "http://example.com", Template: "test"}},
		},
	}

	env := setupTest(t, cr)
	_, err := reconcileFor(t, env.reconciler, "default", "suppress-rule")
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if env.eng.RuleCount() != 1 {
		t.Errorf("expected 1 rule, got %d", env.eng.RuleCount())
	}
}

func TestReconcile_EmptyActions_Fails(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "no-actions", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:    "Single",
			Actions: []secv1alpha1.ActionSpec{},
		},
	}

	env := setupTest(t, cr)
	_, _ = reconcileFor(t, env.reconciler, "default", "no-actions")

	if env.eng.RuleCount() != 0 {
		t.Errorf("expected 0 rules for empty actions, got %d", env.eng.RuleCount())
	}
}

func TestReconcile_EmptyCorrelateBy_Fails(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "empty-correlate", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:        "SingleWithSuppress",
			MatchFields: map[string]string{"reason": "BackOff"},
			SuppressFor: "10m",
			// CorrelateBy intentionally empty
			Actions: []secv1alpha1.ActionSpec{{Type: "webhook", URL: "http://example.com"}},
		},
	}

	env := setupTest(t, cr)
	_, _ = reconcileFor(t, env.reconciler, "default", "empty-correlate")

	if env.eng.RuleCount() != 0 {
		t.Errorf("empty correlateBy: expected 0 rules in engine, got %d", env.eng.RuleCount())
	}
}

func TestReconcile_InvalidWindow_Fails(t *testing.T) {
	cr := &secv1alpha1.CorrelationRule{
		ObjectMeta: metav1.ObjectMeta{Name: "bad-window", Namespace: "default"},
		Spec: secv1alpha1.CorrelationRuleSpec{
			Type:      "Threshold",
			Window:    "not-a-duration",
			Threshold: intPtr(5),
			Actions:   []secv1alpha1.ActionSpec{{Type: "webhook", URL: "http://example.com"}},
		},
	}

	env := setupTest(t, cr)
	_, _ = reconcileFor(t, env.reconciler, "default", "bad-window")

	if env.eng.RuleCount() != 0 {
		t.Errorf("expected 0 rules for invalid window, got %d", env.eng.RuleCount())
	}

	var updated secv1alpha1.CorrelationRule
	if err := env.client.Get(context.Background(), types.NamespacedName{Name: "bad-window", Namespace: "default"}, &updated); err != nil {
		t.Fatalf("failed to get updated CR: %v", err)
	}
	if updated.Status.Ready {
		t.Error("expected status.ready=false for invalid window")
	}
}
