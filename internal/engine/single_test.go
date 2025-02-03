package engine

import (
	"context"
	"testing"
)

func TestSingleProcessor(t *testing.T) {
	testActions := []Action{
		{Type: "webhook", Config: map[string]string{"url": "http://example.com/hook"}},
	}

	t.Run("matches all fields", func(t *testing.T) {
		config := RuleConfig{
			Name: "crash-alert", Type: "Single",
			SourceFilter: "kubernetes-events",
			Actions:      testActions,
			Params: map[string]any{
				"matchFields": map[string]string{"reason": "BackOff", "type": "Warning"},
			},
		}
		event := Event{
			Source: "kubernetes-events",
			Fields: map[string]string{"reason": "BackOff", "type": "Warning", "namespace": "default"},
		}
		p := NewSingleProcessor(config)
		if got := p.ProcessEvent(context.Background(), event); len(got) != 1 {
			t.Errorf("got %d actions, want 1", len(got))
		}
	})

	t.Run("field mismatch returns nil", func(t *testing.T) {
		config := RuleConfig{
			Name: "crash-alert", Type: "Single",
			SourceFilter: "kubernetes-events",
			Actions:      testActions,
			Params: map[string]any{
				"matchFields": map[string]string{"reason": "BackOff", "type": "Warning"},
			},
		}
		event := Event{
			Source: "kubernetes-events",
			Fields: map[string]string{"reason": "BackOff", "type": "Normal"},
		}
		p := NewSingleProcessor(config)
		if got := p.ProcessEvent(context.Background(), event); len(got) != 0 {
			t.Errorf("got %d actions, want 0", len(got))
		}
	})

	t.Run("source filter mismatch returns nil", func(t *testing.T) {
		config := RuleConfig{
			Name: "crash-alert", Type: "Single",
			SourceFilter: "kubernetes-events",
			Actions:      testActions,
			Params: map[string]any{
				"matchFields": map[string]string{"reason": "BackOff"},
			},
		}
		event := Event{
			Source: "prometheus-webhook",
			Fields: map[string]string{"reason": "BackOff"},
		}
		p := NewSingleProcessor(config)
		if got := p.ProcessEvent(context.Background(), event); len(got) != 0 {
			t.Errorf("got %d actions, want 0", len(got))
		}
	})
}

func TestSingleProcessorStop(t *testing.T) {
	p := NewSingleProcessor(RuleConfig{Name: "test", Type: "Single"})
	p.Stop()
	p.Stop() // idempotent
}
