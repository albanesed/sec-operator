package main

import (
	"flag"
	"log/slog"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	secv1alpha1 "github.com/secoperator/sec-operator/api/v1alpha1"
	"github.com/secoperator/sec-operator/internal/action"
	"github.com/secoperator/sec-operator/internal/controller"
	"github.com/secoperator/sec-operator/internal/engine"
	"github.com/secoperator/sec-operator/internal/source"
)

var scheme = runtime.NewScheme()

func init() {
	_ = clientgoscheme.AddToScheme(scheme)
	_ = secv1alpha1.AddToScheme(scheme)
}

func main() {
	var (
		metricsAddr         = flag.String("metrics-addr", ":8080", "address for metrics endpoint")
		probeAddr           = flag.String("health-probe-addr", ":8082", "address for health probe endpoint")
		webhookAddr         = flag.String("webhook-addr", ":8081", "address for the Alertmanager webhook receiver")
		namespace           = flag.String("namespace", "", "namespace to watch (empty = all)")
		enableLeaderElection = flag.Bool("leader-election", false, "enable leader election for HA deployments")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := ctrl.GetConfig()
	if err != nil {
		logger.Error("failed to get kube config", "error", err)
		os.Exit(1)
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: *metricsAddr},
		HealthProbeBindAddress: *probeAddr,
		LeaderElection:         *enableLeaderElection,
		LeaderElectionID:       "sec-operator-leader",
	})
	if err != nil {
		logger.Error("failed to create manager", "error", err)
		os.Exit(1)
	}

	k8sClient, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		logger.Error("failed to create k8s client", "error", err)
		os.Exit(1)
	}

	eng := engine.NewEngine(logger)
	clock := engine.RealClock{}

	reconciler := controller.NewCorrelationRuleReconciler(mgr.GetClient(), mgr.GetScheme(), eng, clock)
	if err := reconciler.SetupWithManager(mgr); err != nil {
		logger.Error("failed to setup controller", "error", err)
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		logger.Error("failed to add health check", "error", err)
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		logger.Error("failed to add ready check", "error", err)
		os.Exit(1)
	}

	eventCh := make(chan engine.Event, 1000)

	dispatcher := action.NewDispatcher()
	dispatcher.Register("webhook", action.NewWebhookExecutor())
	dispatcher.Register("k8s-event", action.NewK8sEventExecutor(k8sClient))

	ctx := ctrl.SetupSignalHandler()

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

	logger.Info("sec-operator started",
		"webhook-addr", *webhookAddr,
		"metrics-addr", *metricsAddr,
		"namespace", *namespace,
	)

	if err := mgr.Start(ctx); err != nil {
		logger.Error("manager error", "error", err)
		os.Exit(1)
	}
}
