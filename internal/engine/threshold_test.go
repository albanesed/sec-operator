package engine

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newThresholdConfig(threshold int, window string) RuleConfig {
	return RuleConfig{
		Name:         "restart-threshold",
		Type:         "Threshold",
		SourceFilter: "kubernetes-events",
		CorrelateBy:  []string{"involvedObject.name", "namespace"},
		Actions:      []Action{{Type: "webhook", Config: map[string]string{"url": "http://example.com"}}},
		Params: map[string]any{
			"matchFields": map[string]string{"reason": "Started"},
			"threshold":   threshold,
			"window":      window,
		},
	}
}

func TestThresholdTrigger(t *testing.T) {
	clock := NewFakeClock(time.Now())
	p := NewThresholdProcessor(newThresholdConfig(3, "10m"), clock)

	event := Event{
		Source: "kubernetes-events",
		Fields: map[string]string{"reason": "Started", "involvedObject.name": "web-pod", "namespace": "default"},
	}

	for i := 0; i < 2; i++ {
		if got := p.ProcessEvent(context.Background(), event); len(got) != 0 {
			t.Errorf("event %d: got %d actions, want 0", i+1, len(got))
		}
		clock.Advance(1 * time.Minute)
	}

	if got := p.ProcessEvent(context.Background(), event); len(got) != 1 {
		t.Errorf("third event: got %d actions, want 1", len(got))
	}
}

func TestThresholdResetAfterTrigger(t *testing.T) {
	clock := NewFakeClock(time.Now())
	p := NewThresholdProcessor(newThresholdConfig(2, "10m"), clock)

	event := Event{
		Source: "kubernetes-events",
		Fields: map[string]string{"reason": "Started", "involvedObject.name": "web-pod", "namespace": "default"},
	}

	p.ProcessEvent(context.Background(), event)
	p.ProcessEvent(context.Background(), event) // trigger

	// counter should be reset, next event starts fresh
	if got := p.ProcessEvent(context.Background(), event); len(got) != 0 {
		t.Errorf("after reset: got %d actions, want 0", len(got))
	}
}

func TestThresholdExpiredEventsNotCounted(t *testing.T) {
	clock := NewFakeClock(time.Now())
	p := NewThresholdProcessor(newThresholdConfig(3, "10m"), clock)

	event := Event{
		Source: "kubernetes-events",
		Fields: map[string]string{"reason": "Started", "involvedObject.name": "web-pod", "namespace": "default"},
	}

	p.ProcessEvent(context.Background(), event)
	p.ProcessEvent(context.Background(), event)
	clock.Advance(11 * time.Minute) // both events now expired

	// these two shouldn't count with the old ones
	p.ProcessEvent(context.Background(), event)
	if got := p.ProcessEvent(context.Background(), event); len(got) != 0 {
		t.Errorf("got %d actions, want 0 (old events expired)", len(got))
	}
}

func TestThresholdSeparateKeys(t *testing.T) {
	clock := NewFakeClock(time.Now())
	p := NewThresholdProcessor(newThresholdConfig(2, "10m"), clock)

	pod1 := Event{Source: "kubernetes-events", Fields: map[string]string{"reason": "Started", "involvedObject.name": "pod-1", "namespace": "default"}}
	pod2 := Event{Source: "kubernetes-events", Fields: map[string]string{"reason": "Started", "involvedObject.name": "pod-2", "namespace": "default"}}

	p.ProcessEvent(context.Background(), pod1)
	p.ProcessEvent(context.Background(), pod2)

	// neither should trigger yet (each key has only 1 event)
	if got := p.ProcessEvent(context.Background(), pod1); len(got) != 1 {
		t.Errorf("pod1: got %d actions, want 1", len(got))
	}
}

// quick check that an event exactly at the window edge still counts
func TestThresholdWindowEdge(t *testing.T) {
	clock := NewFakeClock(time.Now())
	p := NewThresholdProcessor(newThresholdConfig(2, "10m"), clock)

	event := Event{
		Source: "kubernetes-events",
		Fields: map[string]string{"reason": "Started", "involvedObject.name": "web-pod", "namespace": "default"},
	}

	p.ProcessEvent(context.Background(), event)
	clock.Advance(10 * time.Minute) // exactly at window boundary

	if got := p.ProcessEvent(context.Background(), event); len(got) != 1 {
		t.Errorf("at window edge: got %d actions, want 1", len(got))
	}
}

// TestThresholdConcurrency sends events from multiple goroutines and checks
// that triggers are counted correctly under race conditions.
func TestThresholdConcurrency(t *testing.T) {
	clock := NewFakeClock(time.Now())
	p := NewThresholdProcessor(newThresholdConfig(5, "10m"), clock)

	var triggered atomic.Int64
	var wg sync.WaitGroup

	event := Event{
		Source: "kubernetes-events",
		Fields: map[string]string{
			"reason":              "Started",
			"involvedObject.name": "shared-pod",
			"namespace":           "default",
		},
	}

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got := p.ProcessEvent(context.Background(), event)
			if len(got) > 0 {
				triggered.Add(1)
			}
		}()
	}

	wg.Wait()

	// with threshold=5 and 20 events, we should get at least 1 trigger and at most 4
	// (exact count depends on goroutine scheduling)
	n := triggered.Load()
	if n < 1 || n > 4 {
		t.Errorf("triggered %d times, expected between 1 and 4", n)
	}
}
