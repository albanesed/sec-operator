package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/secoperator/sec-operator/internal/engine"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	eng := engine.NewEngine(logger)
	eventCh := make(chan engine.Event, 1000)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	go func() {
		for {
			select {
			case event, ok := <-eventCh:
				if !ok {
					return
				}
				if _, err := eng.ProcessEvent(ctx, event); err != nil {
					logger.Error("engine error", "error", err)
				}
			case <-ctx.Done():
				return
			}
		}
	}()

	logger.Info("starting sec-operator")
	<-ctx.Done()
	eng.Stop()
	logger.Info("stopped")
}
