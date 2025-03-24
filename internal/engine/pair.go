package engine

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// PairProcessor tracks open/close event pairs. If the close event doesn't
// arrive before the window expires, timeout actions fire via actionChan.
type PairProcessor struct {
	config     RuleConfig
	openMatch  map[string]string
	closeMatch map[string]string
	window     time.Duration
	clock      Clock
	actionChan chan<- ActionWithEvent

	mu         sync.Mutex
	operations map[string]*pairOperation
	stopped    bool
}

type pairOperation struct {
	key       string
	timer     Timer
	openEvent Event
	createdAt time.Time
}

func NewPairProcessor(config RuleConfig, clock Clock, actionChan chan<- ActionWithEvent) *PairProcessor {
	return &PairProcessor{
		config:     config,
		openMatch:  extractMatchFieldsKey(config.Params, "openMatch"),
		closeMatch: extractMatchFieldsKey(config.Params, "closeMatch"),
		window:     extractDuration(config.Params, "window"),
		clock:      clock,
		actionChan: actionChan,
		operations: make(map[string]*pairOperation),
	}
}

// ProcessEvent classifies the event as open/close and manages operations.
// Always returns nil — timeout actions go to actionChan asynchronously.
func (p *PairProcessor) ProcessEvent(_ context.Context, event Event) []Action {
	if p.config.SourceFilter != "" && event.Source != p.config.SourceFilter {
		return nil
	}

	isOpen := matchesFields(event, p.openMatch)
	isClose := matchesFields(event, p.closeMatch)

	if !isOpen && !isClose {
		return nil
	}

	correlationKey := buildCorrelationKey(event, p.config.CorrelateBy)

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.stopped {
		return nil
	}

	if isOpen {
		p.handleOpen(correlationKey, event)
	} else if isClose {
		p.handleClose(correlationKey)
	}

	return nil
}

func (p *PairProcessor) handleOpen(key string, event Event) {
	if _, exists := p.operations[key]; exists {
		return // duplicate open, ignore
	}

	op := &pairOperation{
		key:       key,
		openEvent: event,
		createdAt: p.clock.Now(),
	}
	op.timer = p.clock.AfterFunc(p.window, func() {
		p.onTimeout(key)
	})

	p.operations[key] = op
}

func (p *PairProcessor) handleClose(key string) {
	op, exists := p.operations[key]
	if !exists {
		return
	}

	op.timer.Stop()
	delete(p.operations, key)
}

func (p *PairProcessor) onTimeout(key string) {
	p.mu.Lock()

	op, exists := p.operations[key]
	if !exists || p.stopped {
		p.mu.Unlock()
		return
	}

	openEvent := op.openEvent
	delete(p.operations, key)

	// unlock before sending — if we hold the mutex while blocking on the channel
	// and the channel is full, any concurrent ProcessEvent call would deadlock.
	// spent too long debugging this the first time around.
	p.mu.Unlock()

	for _, action := range p.config.Actions {
		select {
		case p.actionChan <- ActionWithEvent{Action: action, Event: openEvent, RuleName: p.config.Name}:
		default:
			slog.Warn("pair: action channel full, dropping timeout action",
				"rule", p.config.Name,
				"key", key,
			)
		}
	}
}

func (p *PairProcessor) Stop() {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.stopped = true

	for _, op := range p.operations {
		op.timer.Stop()
	}
	p.operations = make(map[string]*pairOperation)
}
