// Package engine implements the core event correlation engine.
package engine

import (
	"context"
	"sync"
	"time"
)

// Event is the universal event representation used across all sources.
type Event struct {
	Source    string
	Timestamp time.Time
	Fields    map[string]string
}

type Action struct {
	Type     string            // "webhook", "k8s-event"
	Config   map[string]string
	Template string            // Go text/template rendered with trigger event
}

// ActionWithEvent pairs an action with the event that triggered it,
// used for async delivery (PairWithWindow timeouts).
type ActionWithEvent struct {
	Action   Action
	Event    Event
	RuleName string
}

// RuleConfig holds the parsed configuration for a single correlation rule.
type RuleConfig struct {
	Name         string
	Type         string // "Single", "SingleWithSuppress", "PairWithWindow", "Threshold"
	SourceFilter string
	CorrelateBy  []string
	Params       map[string]any
	Actions      []Action
}

// RuleProcessor is the interface that every rule type must implement.
type RuleProcessor interface {
	// ProcessEvent evaluates the event and returns actions if the rule matches.
	// Must be goroutine-safe.
	ProcessEvent(ctx context.Context, event Event) []Action

	// Stop releases all resources (timers, goroutines).
	Stop()
}

// Clock abstracts time operations so tests can control time.
type Clock interface {
	Now() time.Time
	AfterFunc(d time.Duration, f func()) Timer
}

type Timer interface {
	Stop() bool
}

type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }

type realTimer struct {
	timer *time.Timer
}

func (t *realTimer) Stop() bool { return t.timer.Stop() }

func (RealClock) AfterFunc(d time.Duration, f func()) Timer {
	return &realTimer{timer: time.AfterFunc(d, f)}
}

// FakeClock is a Clock for tests.
type FakeClock struct {
	mu      sync.Mutex
	current time.Time
	timers  []*fakeTimer
}

type fakeTimer struct {
	mu      sync.Mutex
	fireAt  time.Time
	f       func()
	stopped bool
}

func (t *fakeTimer) Stop() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.stopped {
		return false
	}
	t.stopped = true
	return true
}

func NewFakeClock(start time.Time) *FakeClock {
	return &FakeClock{current: start}
}

func (f *FakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.current
}

func (f *FakeClock) AfterFunc(d time.Duration, fn func()) Timer {
	f.mu.Lock()
	defer f.mu.Unlock()

	t := &fakeTimer{
		fireAt: f.current.Add(d),
		f:      fn,
	}
	f.timers = append(f.timers, t)
	return t
}

// Advance moves time forward and fires any expired timers.
func (f *FakeClock) Advance(d time.Duration) {
	f.mu.Lock()

	f.current = f.current.Add(d)

	var toFire []func()
	remaining := make([]*fakeTimer, 0, len(f.timers))

	for _, t := range f.timers {
		t.mu.Lock()
		if !t.stopped && !f.current.Before(t.fireAt) {
			t.stopped = true
			toFire = append(toFire, t.f)
		} else if !t.stopped {
			remaining = append(remaining, t)
		}
		t.mu.Unlock()
	}

	f.timers = remaining
	f.mu.Unlock()

	for _, fn := range toFire {
		fn()
	}
}
