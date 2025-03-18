package engine

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestSuppressProcessor(t *testing.T) {
	startTime := time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)

	testActions := []Action{
		{Type: "webhook", Config: map[string]string{"url": "http://example.com/hook"}},
	}

	baseConfig := RuleConfig{
		Name:         "crashloop-suppress",
		Type:         "SingleWithSuppress",
		SourceFilter: "kubernetes-events",
		CorrelateBy:  []string{"involvedObject.name", "namespace"},
		Actions:      testActions,
		Params: map[string]any{
			"matchFields":  map[string]string{"reason": "BackOff", "type": "Warning"},
			"suppressFor": "10m",
		},
	}

	matchingEvent := Event{
		Source: "kubernetes-events",
		Fields: map[string]string{
			"reason": "BackOff", "type": "Warning",
			"involvedObject.name": "web-pod-1", "namespace": "default",
		},
	}

	t.Run("first event triggers action", func(t *testing.T) {
		clock := NewFakeClock(startTime)
		p := NewSuppressProcessor(baseConfig, clock)

		actions := p.ProcessEvent(context.Background(), matchingEvent)
		if len(actions) != 1 {
			t.Errorf("first event: got %d actions, want 1", len(actions))
		}
	})

	t.Run("second event within window is suppressed", func(t *testing.T) {
		clock := NewFakeClock(startTime)
		p := NewSuppressProcessor(baseConfig, clock)

		p.ProcessEvent(context.Background(), matchingEvent)
		clock.Advance(5 * time.Minute)

		actions := p.ProcessEvent(context.Background(), matchingEvent)
		if len(actions) != 0 {
			t.Errorf("within window: got %d actions, want 0", len(actions))
		}
	})

	t.Run("event after expiry triggers again", func(t *testing.T) {
		clock := NewFakeClock(startTime)
		p := NewSuppressProcessor(baseConfig, clock)

		p.ProcessEvent(context.Background(), matchingEvent)
		clock.Advance(11 * time.Minute)

		actions := p.ProcessEvent(context.Background(), matchingEvent)
		if len(actions) != 1 {
			t.Errorf("after expiry: got %d actions, want 1", len(actions))
		}
	})

	t.Run("different correlateBy key is not suppressed", func(t *testing.T) {
		clock := NewFakeClock(startTime)
		p := NewSuppressProcessor(baseConfig, clock)

		p.ProcessEvent(context.Background(), matchingEvent)

		otherPod := Event{
			Source: "kubernetes-events",
			Fields: map[string]string{
				"reason": "BackOff", "type": "Warning",
				"involvedObject.name": "api-pod-1", "namespace": "default",
			},
		}

		actions := p.ProcessEvent(context.Background(), otherPod)
		if len(actions) != 1 {
			t.Errorf("different key: got %d actions, want 1", len(actions))
		}
	})

	t.Run("event at exact boundary fires again", func(t *testing.T) {
		clock := NewFakeClock(startTime)
		p := NewSuppressProcessor(baseConfig, clock)

		p.ProcessEvent(context.Background(), matchingEvent)
		clock.Advance(10 * time.Minute) // exactly at boundary

		actions := p.ProcessEvent(context.Background(), matchingEvent)
		if len(actions) != 1 {
			t.Errorf("at boundary: got %d actions, want 1", len(actions))
		}
	})
}

// TestSuppressConcurrency verifies that concurrent ProcessEvent calls don't
// cause races on the internal suppress map.
func TestSuppressConcurrency(t *testing.T) {
	clock := NewFakeClock(time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC))
	config := RuleConfig{
		Name: "concurrent-suppress", Type: "SingleWithSuppress",
		CorrelateBy: []string{"involvedObject.name"},
		Actions:     []Action{{Type: "webhook"}},
		Params: map[string]any{
			"matchFields":  map[string]string{"reason": "BackOff"},
			"suppressFor": "5m",
		},
	}
	p := NewSuppressProcessor(config, clock)

	var wg sync.WaitGroup
	pods := []string{"pod-a", "pod-b", "pod-c", "pod-d"}

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			pod := pods[i%len(pods)]
			event := Event{
				Source: "kubernetes-events",
				Fields: map[string]string{
					"reason":              "BackOff",
					"involvedObject.name": pod,
				},
			}
			p.ProcessEvent(context.Background(), event)
		}(i)
	}

	wg.Wait()
}

func TestSuppressProcessorStop(t *testing.T) {
	clock := NewFakeClock(time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC))
	config := RuleConfig{
		Name: "stop-test", Type: "SingleWithSuppress",
		CorrelateBy: []string{"key"},
		Actions:     []Action{{Type: "webhook"}},
		Params: map[string]any{
			"matchFields":  map[string]string{"reason": "test"},
			"suppressFor": "10m",
		},
	}

	p := NewSuppressProcessor(config, clock)
	p.Stop()
	p.Stop() // idempotent
}
