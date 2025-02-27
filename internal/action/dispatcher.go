package action

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/secoperator/sec-operator/internal/engine"
)

// ActionExecutor is the interface for action handlers.
type ActionExecutor interface {
	Execute(ctx context.Context, action engine.Action, triggerEvent engine.Event) error
}

// Dispatcher routes actions to the appropriate executor based on action type.
type Dispatcher struct {
	executors map[string]ActionExecutor
}

func NewDispatcher() *Dispatcher {
	return &Dispatcher{
		executors: make(map[string]ActionExecutor),
	}
}

func (d *Dispatcher) Register(actionType string, executor ActionExecutor) {
	d.executors[actionType] = executor
}

// Dispatch executes an action by routing it to the registered executor.
func (d *Dispatcher) Dispatch(ctx context.Context, action engine.Action, triggerEvent engine.Event) error {
	executor, exists := d.executors[action.Type]
	if !exists {
		slog.Warn("dispatcher: no executor registered for action type",
			"actionType", action.Type,
		)
		return fmt.Errorf("unknown action type: %s", action.Type)
	}

	if err := executor.Execute(ctx, action, triggerEvent); err != nil {
		slog.Error("dispatcher: action execution failed",
			"actionType", action.Type,
			"error", err,
		)
		return fmt.Errorf("dispatch %q: %w", action.Type, err)
	}

	return nil
}
