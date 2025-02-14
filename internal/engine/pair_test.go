package engine

import (
	"context"
	"testing"
	"time"
)

func newPairConfig(window string) RuleConfig {
	return RuleConfig{
		Name:         "deploy-pair",
		Type:         "PairWithWindow",
		SourceFilter: "kubernetes-events",
		CorrelateBy:  []string{"involvedObject.name", "namespace"},
		Actions:      []Action{{Type: "webhook", Config: map[string]string{"url": "http://example.com"}}},
		Params: map[string]any{
			"openMatch":  map[string]string{"reason": "FailedCreate"},
			"closeMatch": map[string]string{"reason": "ScalingReplicaSet"},
			"window":     window,
		},
	}
}

func newPairEvent(reason, name, namespace string) Event {
	return Event{
		Source: "kubernetes-events",
		Fields: map[string]string{
			"reason":              reason,
			"involvedObject.name": name,
			"namespace":           namespace,
		},
	}
}

func TestPairTimeout(t *testing.T) {
	clock := NewFakeClock(time.Now())
	actionCh := make(chan ActionWithEvent, 10)
	p := NewPairProcessor(newPairConfig("5m"), clock, actionCh)

	open := newPairEvent("FailedCreate", "my-deploy", "production")
	p.ProcessEvent(context.Background(), open)

	clock.Advance(6 * time.Minute)

	select {
	case aw := <-actionCh:
		if aw.RuleName != "deploy-pair" {
			t.Errorf("got rule %q, want deploy-pair", aw.RuleName)
		}
	default:
		t.Error("expected action on timeout, got none")
	}
}

func TestPairCloseInTime(t *testing.T) {
	clock := NewFakeClock(time.Now())
	actionCh := make(chan ActionWithEvent, 10)
	p := NewPairProcessor(newPairConfig("5m"), clock, actionCh)

	open := newPairEvent("FailedCreate", "my-deploy", "production")
	close := newPairEvent("ScalingReplicaSet", "my-deploy", "production")

	p.ProcessEvent(context.Background(), open)
	clock.Advance(2 * time.Minute)
	p.ProcessEvent(context.Background(), close)

	clock.Advance(10 * time.Minute)

	select {
	case <-actionCh:
		t.Error("expected no action when close arrives in time")
	default:
	}
}

func TestPairDuplicateOpenIgnored(t *testing.T) {
	clock := NewFakeClock(time.Now())
	actionCh := make(chan ActionWithEvent, 10)
	p := NewPairProcessor(newPairConfig("5m"), clock, actionCh)

	open := newPairEvent("FailedCreate", "my-deploy", "production")
	p.ProcessEvent(context.Background(), open)
	p.ProcessEvent(context.Background(), open) // second open, same key

	clock.Advance(6 * time.Minute)

	count := 0
	for {
		select {
		case <-actionCh:
			count++
		default:
			goto done
		}
	}
done:
	if count != 1 {
		t.Errorf("duplicate open: got %d actions, want 1", count)
	}
}

func TestPairReopenAfterClose(t *testing.T) {
	clock := NewFakeClock(time.Now())
	actionCh := make(chan ActionWithEvent, 10)
	p := NewPairProcessor(newPairConfig("5m"), clock, actionCh)

	open := newPairEvent("FailedCreate", "my-deploy", "production")
	closeEv := newPairEvent("ScalingReplicaSet", "my-deploy", "production")

	p.ProcessEvent(context.Background(), open)
	p.ProcessEvent(context.Background(), closeEv)
	p.ProcessEvent(context.Background(), open) // reopen

	clock.Advance(6 * time.Minute)

	select {
	case <-actionCh:
		// good
	default:
		t.Error("expected timeout action after reopen, got none")
	}
}

func TestPairStopCancelsTimers(t *testing.T) {
	clock := NewFakeClock(time.Now())
	actionCh := make(chan ActionWithEvent, 10)
	p := NewPairProcessor(newPairConfig("5m"), clock, actionCh)

	open := newPairEvent("FailedCreate", "my-deploy", "production")
	p.ProcessEvent(context.Background(), open)

	p.Stop()
	clock.Advance(10 * time.Minute)

	select {
	case <-actionCh:
		t.Error("expected no action after Stop()")
	default:
	}
}

// TODO: test case where event matches both open AND close — currently open wins, need to verify this is right
