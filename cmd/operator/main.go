package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/secoperator/sec-operator/internal/action"
	"github.com/secoperator/sec-operator/internal/engine"
	"github.com/secoperator/sec-operator/internal/source"
)

func main() {
	var (
		webhookAddr = flag.String("webhook-addr", ":8081", "address for the Alertmanager webhook receiver")
		namespace   = flag.String("namespace", "", "namespace to watch (empty = all)")
		kubeconfig  = flag.String("kubeconfig", "", "path to kubeconfig (uses in-cluster config if empty)")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	cfg, err := buildKubeConfig(*kubeconfig)
	if err != nil {
		logger.Error("failed to build kube config", "error", err)
		os.Exit(1)
	}

	k8sClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		logger.Error("failed to create k8s client", "error", err)
		os.Exit(1)
	}

	eng := engine.NewEngine(logger)

	eventCh := make(chan engine.Event, 1000)

	k8sSrc := source.NewK8sEventSource(k8sClient, *namespace, eventCh)
	if err := k8sSrc.Start(ctx); err != nil {
		logger.Error("failed to start k8s event source", "error", err)
		os.Exit(1)
	}

	promSrc := source.NewPrometheusWebhookSource(*webhookAddr, eventCh)
	if err := promSrc.Start(ctx); err != nil {
		logger.Error("failed to start prometheus webhook source", "error", err)
		os.Exit(1)
	}

	dispatcher := action.NewDispatcher()
	dispatcher.Register("webhook", action.NewWebhookExecutor())
	dispatcher.Register("k8s-event", action.NewK8sEventExecutor(k8sClient))

	logger.Info("sec-operator started", "webhook-addr", *webhookAddr, "namespace", *namespace)

	go func() {
		for {
			select {
			case event, ok := <-eventCh:
				if !ok {
					return
				}
				actions, err := eng.ProcessEvent(ctx, event)
				if err != nil {
					logger.Error("engine error", "error", err)
					continue
				}
				for _, a := range actions {
					if err := dispatcher.Dispatch(ctx, a, event); err != nil {
						logger.Error("action dispatch failed", "error", err)
					}
				}

			case aw := <-eng.ActionChan:
				eng.RecordMatch(aw.RuleName, aw.Event.Timestamp)
				if err := dispatcher.Dispatch(ctx, aw.Action, aw.Event); err != nil {
					logger.Error("async action dispatch failed", "error", err)
				}

			case <-ctx.Done():
				return
			}
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down")
	eng.Stop()
}

func buildKubeConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig != "" {
		return clientcmd.BuildConfigFromFlags("", kubeconfig)
	}
	return rest.InClusterConfig()
}
