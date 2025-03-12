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

// receiveWithTimeout reads one event from ch within the given timeout.
// Returns the event and true if received, or zero value and false if timed out.
func receiveWithTimeout(ch <-chan engine.Event, timeout time.Duration) (engine.Event, bool) {
	select {
	case evt := <-ch:
		return evt, true
	case <-time.After(timeout):
		return engine.Event{}, false
	}
}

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

	evt, ok := receiveWithTimeout(eventCh, 3*time.Second)
	if !ok {
		t.Fatal("timed out waiting for event")
	}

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

// Events created before the cache is synced (the initial list from the API server)
// should not be forwarded. The bug was that the informer would fire AddFunc for
// all existing events during the list phase, before we even started watching.
func TestK8sEventSourceDropsEventsBeforeSync(t *testing.T) {
	fakeClient := fake.NewSimpleClientset()

	// create the event BEFORE starting the source
	existing := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pre-existing.abc",
			Namespace: "default",
		},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: "old-pod"},
		Reason:         "Pulled",
		LastTimestamp:  metav1.Time{Time: time.Now().Add(-5 * time.Minute)},
	}
	if _, err := fakeClient.CoreV1().Events("default").Create(context.Background(), existing, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to pre-create event: %v", err)
	}

	eventCh := make(chan engine.Event, 10)
	src := NewK8sEventSource(fakeClient, "", eventCh)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := src.Start(ctx); err != nil {
		t.Fatalf("Start() error: %v", err)
	}
	defer src.Stop()

	// the pre-existing event should NOT appear
	if _, ok := receiveWithTimeout(eventCh, 500*time.Millisecond); ok {
		t.Error("got event from initial list phase — should have been dropped")
	}

	// new events after sync SHOULD appear
	fresh := &corev1.Event{
		ObjectMeta: metav1.ObjectMeta{Name: "fresh.xyz", Namespace: "default"},
		InvolvedObject: corev1.ObjectReference{Kind: "Pod", Name: "new-pod"},
		Reason:         "Started",
		LastTimestamp:  metav1.Time{Time: time.Now()},
	}
	if _, err := fakeClient.CoreV1().Events("default").Create(ctx, fresh, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create fresh event: %v", err)
	}

	if _, ok := receiveWithTimeout(eventCh, 3*time.Second); !ok {
		t.Error("timed out waiting for post-sync event")
	}
}
