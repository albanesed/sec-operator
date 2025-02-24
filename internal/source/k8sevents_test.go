package source

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/secoperator/sec-operator/internal/engine"
)

func TestK8sEventSourceConvertsEvent(t *testing.T) {
	fakeClient := fake.NewSimpleClientset()
	eventCh := make(chan engine.Event, 10)
	src := NewK8sEventSource(fakeClient, "", eventCh)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := src.Start(ctx); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer src.Stop()

	k8sEvent := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-pod-1.abc123",
			Namespace: "default",
		},
		InvolvedObject: corev1.ObjectReference{
			Kind:      "Pod",
			Name:      "web-pod-1",
			Namespace: "default",
		},
		Reason:        "BackOff",
		Message:       "Back-off restarting failed container",
		Type:          "Warning",
		Source:        corev1.EventSource{Component: "kubelet"},
		LastTimestamp: metav1.Time{Time: time.Date(2025, 2, 1, 12, 0, 0, 0, time.UTC)},
	}

	if _, err := fakeClient.CoreV1().Events("default").Create(ctx, k8sEvent, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create event: %v", err)
	}

	select {
	case evt := <-eventCh:
		if evt.Source != "kubernetes-events" {
			t.Errorf("Source = %q, want %q", evt.Source, "kubernetes-events")
		}
		if got := evt.Fields["reason"]; got != "BackOff" {
			t.Errorf("reason = %q, want %q", got, "BackOff")
		}
		if got := evt.Fields["involvedObject.name"]; got != "web-pod-1" {
			t.Errorf("involvedObject.name = %q, want %q", got, "web-pod-1")
		}
		if got := evt.Fields["source.component"]; got != "kubelet" {
			t.Errorf("source.component = %q, want %q", got, "kubelet")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for event")
	}
}

func TestK8sEventSourceStopIdempotent(t *testing.T) {
	fakeClient := fake.NewSimpleClientset()
	eventCh := make(chan engine.Event, 10)
	src := NewK8sEventSource(fakeClient, "", eventCh)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := src.Start(ctx); err != nil {
		t.Fatalf("Start() error: %v", err)
	}

	src.Stop()
	src.Stop()
	src.Stop()
}
