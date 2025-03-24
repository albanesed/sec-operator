package engine

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// Engine is the central event router. It maintains a registry of named
// RuleProcessors and fans out events to all of them.
type Engine struct {
	mu         sync.RWMutex
	processors map[string]RuleProcessor

	// ActionChan receives async actions from stateful rules (e.g. PairWithWindow timeouts).
	ActionChan chan ActionWithEvent

	done     chan struct{}
	stopOnce sync.Once

	statsMu     sync.Mutex
	matchCounts map[string]int64
	matchTimes  map[string]time.Time

	logger *slog.Logger
}

func NewEngine(logger *slog.Logger) *Engine {
	if logger == nil {
		logger = slog.Default()
	}

	return &Engine{
		processors:  make(map[string]RuleProcessor),
		ActionChan:  make(chan ActionWithEvent, 100),
		done:        make(chan struct{}),
		matchCounts: make(map[string]int64),
		matchTimes:  make(map[string]time.Time),
		logger:      logger,
	}
}

// AddRule registers a processor. If a rule with the same name exists,
// it is stopped and replaced.
func (e *Engine) AddRule(config RuleConfig, processor RuleProcessor) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if existing, ok := e.processors[config.Name]; ok {
		e.logger.Info("replacing existing rule",
			"rule", config.Name,
			"type", config.Type,
		)
		existing.Stop()
	}

	e.processors[config.Name] = processor

	e.logger.Info("rule added",
		"rule", config.Name,
		"type", config.Type,
		"total_rules", len(e.processors),
	)
}

func (e *Engine) RemoveRule(name string) {
	e.mu.Lock()
	processor, ok := e.processors[name]
	if !ok {
		e.mu.Unlock()
		e.logger.Warn("attempted to remove non-existent rule", "rule", name)
		return
	}
	processor.Stop()
	delete(e.processors, name)
	total := len(e.processors)
	e.mu.Unlock()

	e.statsMu.Lock()
	delete(e.matchCounts, name)
	delete(e.matchTimes, name)
	e.statsMu.Unlock()

	e.logger.Info("rule removed",
		"rule", name,
		"total_rules", total,
	)
}

// ProcessEvent routes an event to all registered processors and collects actions.
func (e *Engine) ProcessEvent(ctx context.Context, event Event) ([]Action, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("context cancelled: %w", err)
	}

	// mu.RLock lets multiple ProcessEvent calls run concurrently.
	// statsMu is always acquired while holding mu.RLock — never the reverse.
	e.mu.RLock()
	defer e.mu.RUnlock()

	var actions []Action

	for name, processor := range e.processors {
		result := processor.ProcessEvent(ctx, event)
		if len(result) > 0 {
			e.logger.Debug("rule matched",
				"rule", name,
				"event_source", event.Source,
				"actions_count", len(result),
			)
			actions = append(actions, result...)

			e.statsMu.Lock()
			e.matchCounts[name]++
			e.matchTimes[name] = event.Timestamp
			e.statsMu.Unlock()
		}
	}

	return actions, nil
}

func (e *Engine) Stop() {
	e.stopOnce.Do(func() {
		e.mu.Lock()
		defer e.mu.Unlock()

		for name, processor := range e.processors {
			e.logger.Info("stopping rule", "rule", name)
			processor.Stop()
		}

		e.processors = make(map[string]RuleProcessor)
		close(e.done)
		e.logger.Info("engine stopped")
	})
}

func (e *Engine) RuleCount() int {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return len(e.processors)
}

func (e *Engine) Done() <-chan struct{} {
	return e.done
}

func (e *Engine) MatchStats(ruleName string) (int64, time.Time) {
	e.statsMu.Lock()
	defer e.statsMu.Unlock()
	return e.matchCounts[ruleName], e.matchTimes[ruleName]
}

// RecordMatch updates stats for a rule — called by async processors like PairWithWindow.
func (e *Engine) RecordMatch(ruleName string, timestamp time.Time) {
	e.statsMu.Lock()
	e.matchCounts[ruleName]++
	e.matchTimes[ruleName] = timestamp
	e.statsMu.Unlock()
}
