package engine

import (
	"context"
	"sync"
	"time"
)

// SuppressProcessor is like Single but suppresses repeated matches for a duration.
// It maintains a per-key suppress map (correlationKey → expiry), cleaned lazily when it grows large.
type SuppressProcessor struct {
	config      RuleConfig
	matchFields map[string]string
	duration    time.Duration
	clock       Clock

	mu          sync.Mutex
	suppressMap map[string]time.Time
}

func NewSuppressProcessor(config RuleConfig, clock Clock) *SuppressProcessor {
	return &SuppressProcessor{
		config:      config,
		matchFields: extractMatchFields(config.Params),
		duration:    extractDuration(config.Params, "suppressFor"),
		clock:       clock,
		suppressMap: make(map[string]time.Time),
	}
}

func (s *SuppressProcessor) ProcessEvent(_ context.Context, event Event) []Action {
	if s.config.SourceFilter != "" && event.Source != s.config.SourceFilter {
		return nil
	}

	if !matchesFields(event, s.matchFields) {
		return nil
	}

	correlationKey := buildCorrelationKey(event, s.config.CorrelateBy)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now()

	if expiresAt, exists := s.suppressMap[correlationKey]; exists {
		if now.Before(expiresAt) {
			return nil
		}
	}

	s.suppressMap[correlationKey] = now.Add(s.duration)

	if len(s.suppressMap) > 100 {
		for k, expiresAt := range s.suppressMap {
			if !now.Before(expiresAt) {
				delete(s.suppressMap, k)
			}
		}
	}

	return s.config.Actions
}

func (s *SuppressProcessor) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.suppressMap = make(map[string]time.Time)
}
