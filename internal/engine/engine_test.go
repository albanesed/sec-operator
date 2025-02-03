package engine

import (
	"context"
	"testing"
	"time"
)

type mockProcessor struct {
	actions        []Action
	eventsReceived []Event
	stopped        bool
}

func (m *mockProcessor) ProcessEvent(_ context.Context, event Event) []Action {
	m.eventsReceived = append(m.eventsReceived, event)
	return m.actions
}

func (m *mockProcessor) Stop() {
	m.stopped = true
}

func newTestEvent(source string, fields map[string]string) Event {
	return Event{
		Source:    source,
		Timestamp: time.Now(),
		Fields:    fields,
	}
}

func TestAddRule(t *testing.T) {
	eng := NewEngine(nil)
	mock := &mockProcessor{}
	config := RuleConfig{Name: "test-rule", Type: "Single"}

	eng.AddRule(config, mock)

	if got := eng.RuleCount(); got != 1 {
		t.Errorf("RuleCount() = %d, want 1", got)
	}
}

func TestAddRuleReplacesExisting(t *testing.T) {
	eng := NewEngine(nil)
	oldMock := &mockProcessor{}
	newMock := &mockProcessor{}
	config := RuleConfig{Name: "same-name-rule", Type: "Single"}

	eng.AddRule(config, oldMock)
	eng.AddRule(config, newMock)

	if !oldMock.stopped {
		t.Error("old processor was not stopped when replaced")
	}
	if got := eng.RuleCount(); got != 1 {
		t.Errorf("RuleCount() = %d, want 1", got)
	}
}

func TestRemoveRule(t *testing.T) {
	eng := NewEngine(nil)
	mock := &mockProcessor{}
	config := RuleConfig{Name: "rule-to-remove", Type: "Single"}

	eng.AddRule(config, mock)
	eng.RemoveRule("rule-to-remove")

	if !mock.stopped {
		t.Error("processor was not stopped on removal")
	}
	if got := eng.RuleCount(); got != 0 {
		t.Errorf("RuleCount() = %d, want 0", got)
	}
}

func TestRemoveRuleNonExistent(t *testing.T) {
	eng := NewEngine(nil)
	eng.RemoveRule("does-not-exist")

	if got := eng.RuleCount(); got != 0 {
		t.Errorf("RuleCount() = %d, want 0", got)
	}
}

func TestProcessEventRoutesToAllProcessors(t *testing.T) {
	eng := NewEngine(nil)
	mock1 := &mockProcessor{}
	mock2 := &mockProcessor{}

	eng.AddRule(RuleConfig{Name: "rule-1", Type: "Single"}, mock1)
	eng.AddRule(RuleConfig{Name: "rule-2", Type: "Single"}, mock2)

	event := newTestEvent("test-source", map[string]string{"key": "value"})
	_, err := eng.ProcessEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("ProcessEvent() returned unexpected error: %v", err)
	}

	if len(mock1.eventsReceived) != 1 {
		t.Errorf("mock1 received %d events, want 1", len(mock1.eventsReceived))
	}
	if len(mock2.eventsReceived) != 1 {
		t.Errorf("mock2 received %d events, want 1", len(mock2.eventsReceived))
	}
}

func TestProcessEventCollectsActions(t *testing.T) {
	eng := NewEngine(nil)

	mock1 := &mockProcessor{
		actions: []Action{
			{Type: "webhook", Config: map[string]string{"url": "http://example.com"}},
		},
	}
	mock2 := &mockProcessor{
		actions: []Action{
			{Type: "k8s-event", Template: "event 1"},
			{Type: "k8s-event", Template: "event 2"},
		},
	}
	mock3 := &mockProcessor{}

	eng.AddRule(RuleConfig{Name: "rule-1", Type: "Single"}, mock1)
	eng.AddRule(RuleConfig{Name: "rule-2", Type: "Single"}, mock2)
	eng.AddRule(RuleConfig{Name: "rule-3", Type: "Single"}, mock3)

	event := newTestEvent("test-source", map[string]string{})
	actions, err := eng.ProcessEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("ProcessEvent() returned unexpected error: %v", err)
	}

	if len(actions) != 3 {
		t.Errorf("ProcessEvent() returned %d actions, want 3", len(actions))
	}
}

func TestProcessEventNoRules(t *testing.T) {
	eng := NewEngine(nil)

	event := newTestEvent("test-source", map[string]string{"key": "value"})
	actions, err := eng.ProcessEvent(context.Background(), event)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(actions) != 0 {
		t.Errorf("ProcessEvent() returned %d actions, want 0", len(actions))
	}
}

func TestEngineStop(t *testing.T) {
	eng := NewEngine(nil)
	mock1 := &mockProcessor{}
	mock2 := &mockProcessor{}

	eng.AddRule(RuleConfig{Name: "rule-1", Type: "Single"}, mock1)
	eng.AddRule(RuleConfig{Name: "rule-2", Type: "Threshold"}, mock2)

	eng.Stop()

	if !mock1.stopped {
		t.Error("mock1 was not stopped")
	}
	if !mock2.stopped {
		t.Error("mock2 was not stopped")
	}
	if got := eng.RuleCount(); got != 0 {
		t.Errorf("RuleCount() = %d after Stop(), want 0", got)
	}
}

func TestEngineStopIdempotent(t *testing.T) {
	eng := NewEngine(nil)
	mock := &mockProcessor{}
	eng.AddRule(RuleConfig{Name: "rule-1", Type: "Single"}, mock)

	eng.Stop()
	eng.Stop() // must NOT panic
}

// TODO: test ProcessEvent with context cancelled midway through — tricky because of the goroutine scheduling
