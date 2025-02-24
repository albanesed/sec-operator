package action

import (
	"context"
	"fmt"
	"testing"

	"github.com/secoperator/sec-operator/internal/engine"
)

type mockExecutor struct {
	called     bool
	lastAction engine.Action
	lastEvent  engine.Event
	err        error
}

func (m *mockExecutor) Execute(_ context.Context, action engine.Action, event engine.Event) error {
	m.called = true
	m.lastAction = action
	m.lastEvent = event
	return m.err
}

func TestDispatcherRoutesToCorrectExecutor(t *testing.T) {
	dispatcher := NewDispatcher()

	webhookExec := &mockExecutor{}
	k8sExec := &mockExecutor{}

	dispatcher.Register("webhook", webhookExec)
	dispatcher.Register("k8s-event", k8sExec)

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{"url": "http://example.com"},
		Template: "test",
	}

	event := engine.Event{
		Source: "kubernetes-events",
		Fields: map[string]string{"reason": "BackOff"},
	}

	err := dispatcher.Dispatch(context.Background(), action, event)
	if err != nil {
		t.Fatalf("Dispatch returned error: %v", err)
	}

	if !webhookExec.called {
		t.Error("webhook executor was not called")
	}
	if k8sExec.called {
		t.Error("k8s-event executor should not have been called")
	}
	if webhookExec.lastAction.Type != "webhook" {
		t.Errorf("action type = %q, want %q", webhookExec.lastAction.Type, "webhook")
	}
}

func TestDispatcherUnknownTypeReturnsError(t *testing.T) {
	dispatcher := NewDispatcher()

	action := engine.Action{
		Type:     "unknown-type",
		Template: "test",
	}

	err := dispatcher.Dispatch(context.Background(), action, engine.Event{Source: "test"})
	if err == nil {
		t.Fatal("Dispatch should return error for unknown action type")
	}
}

func TestDispatcherPropagatesExecutorError(t *testing.T) {
	dispatcher := NewDispatcher()

	failingExec := &mockExecutor{
		err: fmt.Errorf("connection refused"),
	}

	dispatcher.Register("webhook", failingExec)

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{"url": "http://example.com"},
		Template: "test",
	}

	err := dispatcher.Dispatch(context.Background(), action, engine.Event{Source: "test"})
	if err == nil {
		t.Fatal("Dispatch should propagate executor errors")
	}
}
