package controller

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"

	secv1alpha1 "github.com/secoperator/sec-operator/api/v1alpha1"
	"github.com/secoperator/sec-operator/internal/engine"
)

var validRuleTypes = map[string]bool{
	"Single":             true,
	"SingleWithSuppress": true,
	"PairWithWindow":     true,
	"Threshold":          true,
}

// CorrelationRuleReconciler reconciles CorrelationRule objects.
type CorrelationRuleReconciler struct {
	client.Client
	scheme         *runtime.Scheme
	engine         *engine.Engine
	clock          engine.Clock
	lastGeneration map[string]int64
}

func NewCorrelationRuleReconciler(c client.Client, scheme *runtime.Scheme, eng *engine.Engine, clock engine.Clock) *CorrelationRuleReconciler {
	return &CorrelationRuleReconciler{
		Client:         c,
		scheme:         scheme,
		engine:         eng,
		clock:          clock,
		lastGeneration: make(map[string]int64),
	}
}

func (r *CorrelationRuleReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&secv1alpha1.CorrelationRule{}).
		Complete(r)
}

// Reconcile handles create/update/delete of CorrelationRule resources.
func (r *CorrelationRuleReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	ruleName := req.Namespace + "/" + req.Name

	var cr secv1alpha1.CorrelationRule
	if err := r.Get(ctx, req.NamespacedName, &cr); err != nil {
		if errors.IsNotFound(err) {
			logger.Info("CorrelationRule deleted, removing from engine", "rule", ruleName)
			r.engine.RemoveRule(ruleName)
			delete(r.lastGeneration, ruleName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("controller.Reconcile: %w", err)
	}

	// only rebuild if spec changed — Generation increments only on spec changes,
	// this prevents resetting stateful processors on every stats requeue
	lastGen, seen := r.lastGeneration[ruleName]
	if !seen || lastGen != cr.Generation {
		config, processor, err := r.buildRule(ruleName, &cr.Spec)
		if err != nil {
			logger.Error(err, "validation failed", "rule", ruleName)
			return ctrl.Result{}, r.updateStatus(ctx, &cr, false, err.Error())
		}

		r.engine.AddRule(config, processor)
		r.lastGeneration[ruleName] = cr.Generation
		logger.Info("rule synced to engine", "rule", ruleName, "type", cr.Spec.Type)
	}

	totalMatches, lastMatchTime := r.engine.MatchStats(ruleName)
	cr.Status.TotalMatches = totalMatches
	if !lastMatchTime.IsZero() {
		cr.Status.LastMatchTime = lastMatchTime.UTC().Format(time.RFC3339)
	}

	return ctrl.Result{RequeueAfter: 30 * time.Second}, r.updateStatus(ctx, &cr, true, "Rule active")
}

func (r *CorrelationRuleReconciler) buildRule(name string, spec *secv1alpha1.CorrelationRuleSpec) (engine.RuleConfig, engine.RuleProcessor, error) {
	if !validRuleTypes[spec.Type] {
		return engine.RuleConfig{}, nil, fmt.Errorf("invalid rule type %q", spec.Type)
	}

	if len(spec.Actions) == 0 {
		return engine.RuleConfig{}, nil, fmt.Errorf("actions must not be empty")
	}

	config := engine.RuleConfig{
		Name:         name,
		Type:         spec.Type,
		SourceFilter: spec.SourceFilter,
		CorrelateBy:  spec.CorrelateBy,
		Params:       make(map[string]any),
		Actions:      convertActions(spec.Actions, name),
	}

	var processor engine.RuleProcessor

	switch spec.Type {
	case "Single":
		config.Params["matchFields"] = spec.MatchFields
		processor = engine.NewSingleProcessor(config)

	case "SingleWithSuppress":
		config.Params["matchFields"] = spec.MatchFields
		if len(spec.CorrelateBy) == 0 {
			return engine.RuleConfig{}, nil, fmt.Errorf("correlateBy is required for SingleWithSuppress")
		}
		if spec.SuppressFor == "" {
			return engine.RuleConfig{}, nil, fmt.Errorf("suppressFor is required for SingleWithSuppress")
		}
		if _, err := time.ParseDuration(spec.SuppressFor); err != nil {
			return engine.RuleConfig{}, nil, fmt.Errorf("controller.buildRule: invalid suppressFor %q: %w", spec.SuppressFor, err)
		}
		config.Params["suppressFor"] = spec.SuppressFor
		processor = engine.NewSuppressProcessor(config, r.clock)

	case "PairWithWindow":
		if len(spec.CorrelateBy) == 0 {
			return engine.RuleConfig{}, nil, fmt.Errorf("correlateBy is required for PairWithWindow")
		}
		if len(spec.OpenMatch) == 0 {
			return engine.RuleConfig{}, nil, fmt.Errorf("controller.buildRule: openMatch is required for PairWithWindow")
		}
		if len(spec.CloseMatch) == 0 {
			return engine.RuleConfig{}, nil, fmt.Errorf("controller.buildRule: closeMatch is required for PairWithWindow")
		}
		if spec.Window == "" {
			return engine.RuleConfig{}, nil, fmt.Errorf("controller.buildRule: window is required for PairWithWindow")
		}
		if _, err := time.ParseDuration(spec.Window); err != nil {
			return engine.RuleConfig{}, nil, fmt.Errorf("controller.buildRule: invalid window %q: %w", spec.Window, err)
		}
		config.Params["openMatch"] = spec.OpenMatch
		config.Params["closeMatch"] = spec.CloseMatch
		config.Params["window"] = spec.Window
		processor = engine.NewPairProcessor(config, r.clock, r.engine.ActionChan)

	case "Threshold":
		config.Params["matchFields"] = spec.MatchFields
		if spec.Threshold == nil || *spec.Threshold <= 0 {
			return engine.RuleConfig{}, nil, fmt.Errorf("threshold must be > 0")
		}
		if len(spec.CorrelateBy) == 0 {
			return engine.RuleConfig{}, nil, fmt.Errorf("correlateBy is required for Threshold")
		}
		if spec.Window == "" {
			return engine.RuleConfig{}, nil, fmt.Errorf("controller.buildRule: window is required for Threshold")
		}
		if _, err := time.ParseDuration(spec.Window); err != nil {
			return engine.RuleConfig{}, nil, fmt.Errorf("controller.buildRule: invalid window %q: %w", spec.Window, err)
		}
		config.Params["window"] = spec.Window
		config.Params["threshold"] = *spec.Threshold
		processor = engine.NewThresholdProcessor(config, r.clock)
	}

	return config, processor, nil
}

func convertActions(specs []secv1alpha1.ActionSpec, ruleName string) []engine.Action {
	actions := make([]engine.Action, len(specs))
	for i, s := range specs {
		actions[i] = engine.Action{
			Type:     s.Type,
			Config:   map[string]string{"ruleName": ruleName},
			Template: s.Template,
		}
		if s.URL != "" {
			actions[i].Config["url"] = s.URL
		}
	}
	return actions
}

func (r *CorrelationRuleReconciler) updateStatus(ctx context.Context, cr *secv1alpha1.CorrelationRule, ready bool, message string) error {
	cr.Status.Ready = ready
	cr.Status.Message = message
	if err := r.Status().Update(ctx, cr); err != nil {
		return fmt.Errorf("status update failed: %w", err)
	}
	return nil
}
