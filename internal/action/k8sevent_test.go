package action

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/secoperator/sec-operator/internal/engine"
)

func TestK8sEventExecutorCreatesEvent(t *testing.T) {
	client := fake.NewSimpleClientset()
	executor := NewK8sEventExecutor(client)

	action := engine.Action{
		Type:     "k8s-event",
		Config:   map[string]string{"ruleName": "default/restart-threshold"},
		Template: `Pod {{ index .Fields "involvedObject.name" }} restarted too many times`,
	}

	triggerEvent := engine.Event{
		Source:    "kubernetes-events",
		Timestamp: time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC),
		Fields: map[string]string{
			"involvedObject.name": "web-pod-1",
			"namespace":           "production",
		},
	}

	err := executor.Execute(context.Background(), action, triggerEvent)
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}

	events, err := client.CoreV1().Events("production").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("failed to list events: %v", err)
	}
	if len(events.Items) != 1 {
		t.Fatalf("got %d events, want 1", len(events.Items))
	}

	created := events.Items[0]
	expectedMessage := "Pod web-pod-1 restarted too many times"
	if created.Message != expectedMessage {
		t.Errorf("Message = %q, want %q", created.Message, expectedMessage)
	}
	if created.Namespace != "production" {
		t.Errorf("Namespace = %q, want %q", created.Namespace, "production")
	}
}

// When the trigger event has no "namespace" field, the k8s event should be
// created in the "default" namespace.
func TestK8sEventExecutorDefaultNamespace(t *testing.T) {
	client := fake.NewSimpleClientset()
	executor := NewK8sEventExecutor(client)

	action := engine.Action{
		Type:     "k8s-event",
		Template: "Alert triggered",
	}

	triggerEvent := engine.Event{
		Source: "prometheus-webhook",
		Fields: map[string]string{"alertname": "HighCPU"},
	}

	err := executor.Execute(context.Background(), action, triggerEvent)
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}

	events, err := client.CoreV1().Events("default").List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatalf("failed to list events: %v", err)
	}
	if len(events.Items) != 1 {
		t.Fatalf("got %d events, want 1", len(events.Items))
	}
	if events.Items[0].Namespace != "default" {
		t.Errorf("Namespace = %q, want %q", events.Items[0].Namespace, "default")
	}
}
