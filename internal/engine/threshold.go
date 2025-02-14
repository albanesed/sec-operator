package engine

import (
	"context"
	"sync"
	"time"
)

// ThresholdProcessor counts events per correlation key in a sliding window
// and fires when the count reaches the configured threshold.
type ThresholdProcessor struct {
	config      RuleConfig
	matchFields map[string]string
	window      time.Duration
	threshold   int
	clock       Clock

	mu      sync.Mutex
	buckets map[string][]time.Time
}

func NewThresholdProcessor(config RuleConfig, clock Clock) *ThresholdProcessor {
	return &ThresholdProcessor{
		config:      config,
		matchFields: extractMatchFields(config.Params),
		window:      extractDuration(config.Params, "window"),
		threshold:   extractThreshold(config.Params, "threshold"),
		clock:       clock,
		buckets:     make(map[string][]time.Time),
	}
}

func (tp *ThresholdProcessor) ProcessEvent(_ context.Context, event Event) []Action {
	if tp.threshold <= 0 {
		return nil
	}

	if tp.config.SourceFilter != "" && event.Source != tp.config.SourceFilter {
		return nil
	}

	if !matchesFields(event, tp.matchFields) {
		return nil
	}

	correlationKey := buildCorrelationKey(event, tp.config.CorrelateBy)

	tp.mu.Lock()
	defer tp.mu.Unlock()

	now := tp.clock.Now()
	cutoff := now.Add(-tp.window)

	var fresh []time.Time
	for _, ts := range tp.buckets[correlationKey] {
		if !ts.Before(cutoff) {
			fresh = append(fresh, ts)
		}
	}
	fresh = append(fresh, now)

	if len(fresh) >= tp.threshold {
		delete(tp.buckets, correlationKey)
		return tp.config.Actions
	}

	tp.buckets[correlationKey] = fresh

	if len(tp.buckets) > 50 {
		for k, ts := range tp.buckets {
			if k == correlationKey {
				continue
			}
			allExpired := true
			for _, t := range ts {
				if !t.Before(cutoff) {
					allExpired = false
					break
				}
			}
			if allExpired {
				delete(tp.buckets, k)
			}
		}
	}

	return nil
}

func (tp *ThresholdProcessor) Stop() {
	tp.mu.Lock()
	defer tp.mu.Unlock()
	tp.buckets = make(map[string][]time.Time)
}
