package source

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/secoperator/sec-operator/internal/engine"
)

// K8sEventSource watches Kubernetes Events via SharedInformer and converts
// them into engine.Event for the correlation engine.
type K8sEventSource struct {
	client    kubernetes.Interface
	namespace string // empty = all namespaces
	eventCh   chan<- engine.Event
	stopCh    chan struct{}
	stopOnce  sync.Once
	factory   informers.SharedInformerFactory

	initialSyncDone atomic.Bool
}

func NewK8sEventSource(client kubernetes.Interface, namespace string, eventCh chan<- engine.Event) *K8sEventSource {
	return &K8sEventSource{
		client:    client,
		namespace: namespace,
		eventCh:   eventCh,
	}
}

// Start begins watching Kubernetes Events and converting them to engine events.
// Blocks until the informer cache is synced, then returns.
func (s *K8sEventSource) Start(ctx context.Context) error {
	s.stopCh = make(chan struct{})

	if s.namespace != "" {
		s.factory = informers.NewSharedInformerFactoryWithOptions(
			s.client,
			0,
			informers.WithNamespace(s.namespace),
		)
	} else {
		s.factory = informers.NewSharedInformerFactory(s.client, 0)
	}

	eventInformer := s.factory.Core().V1().Events().Informer()

	// we handle both Add and Update — Update means the event count was incremented
	// (same condition happened again). Delete is just GC, not interesting.
	eventInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			s.onEvent(obj)
		},
		UpdateFunc: func(_, newObj interface{}) {
			s.onEvent(newObj)
		},
	})

	s.factory.Start(s.stopCh)

	slog.Info("k8sevents: waiting for cache sync",
		"namespace", s.namespaceForLog(),
	)

	if !cache.WaitForCacheSync(ctx.Done(), eventInformer.HasSynced) {
		slog.Warn("k8sevents: cache sync was interrupted (context cancelled)")
		return fmt.Errorf("cache sync interrupted: %w", ctx.Err())
	}

	s.initialSyncDone.Store(true)

	slog.Info("k8sevents: cache synced, watching for events",
		"namespace", s.namespaceForLog(),
	)

	go func() {
		<-ctx.Done()
		s.Stop()
	}()

	return nil
}

func (s *K8sEventSource) Stop() {
	s.stopOnce.Do(func() {
		if s.stopCh != nil {
			close(s.stopCh)
		}
		slog.Info("k8sevents: stopped",
			"namespace", s.namespaceForLog(),
		)
	})
}

func (s *K8sEventSource) onEvent(obj interface{}) {
	if !s.initialSyncDone.Load() {
		return
	}

	k8sEvent, ok := obj.(*corev1.Event)
	if !ok {
		slog.Warn("k8sevents: received non-Event object, skipping")
		return
	}

	// prefer EventTime (more precise), fallback to LastTimestamp
	timestamp := k8sEvent.EventTime.Time
	if timestamp.IsZero() {
		timestamp = k8sEvent.LastTimestamp.Time
	}
	if timestamp.IsZero() {
		timestamp = time.Now()
	}

	engineEvent := engine.Event{
		Source:    "kubernetes-events",
		Timestamp: timestamp,
		Fields: map[string]string{
			"reason":                   k8sEvent.Reason,
			"message":                  k8sEvent.Message,
			"type":                     k8sEvent.Type,
			"namespace":                k8sEvent.Namespace,
			"involvedObject.kind":      k8sEvent.InvolvedObject.Kind,
			"involvedObject.name":      k8sEvent.InvolvedObject.Name,
			"involvedObject.namespace": k8sEvent.InvolvedObject.Namespace,
			"source.component":         k8sEvent.Source.Component,
		},
	}

	slog.Debug("k8sevents: got event", "reason", k8sEvent.Reason, "obj", k8sEvent.InvolvedObject.Name)

	select {
	case s.eventCh <- engineEvent:
	default:
		slog.Warn("k8sevents: event channel full, dropping event",
			"reason", k8sEvent.Reason,
			"involvedObject", k8sEvent.InvolvedObject.Name,
		)
	}
}

func (s *K8sEventSource) namespaceForLog() string {
	if s.namespace == "" {
		return "all"
	}
	return s.namespace
}
