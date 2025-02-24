package source

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/secoperator/sec-operator/internal/engine"
)

// Alertmanager webhook payload types.
// See https://prometheus.io/docs/alerting/latest/configuration/#webhook_config

type alertmanagerPayload struct {
	Alerts []alertmanagerAlert `json:"alerts"`
}

type alertmanagerAlert struct {
	Status      string            `json:"status"`
	Labels      map[string]string `json:"labels"`
	Annotations map[string]string `json:"annotations"`
	StartsAt    time.Time         `json:"startsAt"`
}

// PrometheusWebhookSource receives Alertmanager webhook notifications and
// converts them into engine.Event for the correlation engine.
type PrometheusWebhookSource struct {
	addr       string
	eventCh    chan<- engine.Event
	server     *http.Server
	stopOnce   sync.Once
	actualAddr string // bound address after Start
}

func NewPrometheusWebhookSource(addr string, eventCh chan<- engine.Event) *PrometheusWebhookSource {
	return &PrometheusWebhookSource{
		addr:    addr,
		eventCh: eventCh,
	}
}

// Start begins listening for webhook notifications.
func (s *PrometheusWebhookSource) Start(ctx context.Context) error {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook", s.handleWebhook)

	s.server = &http.Server{
		Handler: mux,
	}

	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", s.addr, err)
	}

	s.actualAddr = ln.Addr().String()

	slog.Info("promwebhook: listening", "addr", s.actualAddr)

	go func() {
		if err := s.server.Serve(ln); err != nil && err != http.ErrServerClosed {
			slog.Error("promwebhook: server error", "error", err)
		}
	}()

	go func() {
		<-ctx.Done()
		s.Stop()
	}()

	return nil
}

func (s *PrometheusWebhookSource) Stop() {
	s.stopOnce.Do(func() {
		if s.server != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := s.server.Shutdown(ctx); err != nil {
				slog.Error("promwebhook: shutdown error", "error", err)
			}
		}
		slog.Info("promwebhook: stopped")
	})
}

func (s *PrometheusWebhookSource) Addr() string {
	return s.actualAddr
}

func (s *PrometheusWebhookSource) handleWebhook(w http.ResponseWriter, r *http.Request) {
	const maxBodySize = 1 << 20 // 1 MB
	r.Body = http.MaxBytesReader(w, r.Body, maxBodySize)

	var payload alertmanagerPayload
	if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
		slog.Warn("promwebhook: invalid JSON payload", "error", err)
		http.Error(w, "invalid JSON payload", http.StatusBadRequest)
		return
	}

	slog.Debug("promwebhook: received webhook", "alertCount", len(payload.Alerts))

	for _, alert := range payload.Alerts {
		event := s.alertToEvent(alert)
		select {
		case s.eventCh <- event:
		default:
			slog.Warn("promwebhook: event channel full, dropping alert",
				"alertname", alert.Labels["alertname"],
				"status", alert.Status,
			)
		}
	}

	w.WriteHeader(http.StatusOK)
}

func (s *PrometheusWebhookSource) alertToEvent(alert alertmanagerAlert) engine.Event {
	fields := make(map[string]string)

	fields["status"] = alert.Status

	// these are the most commonly used in rules, so we keep them at top level
	topLevelLabels := map[string]bool{
		"alertname": true,
		"severity":  true,
		"namespace": true,
	}

	for key, value := range alert.Labels {
		if topLevelLabels[key] {
			fields[key] = value
		} else {
			fields["label."+key] = value
		}
	}

	for key, value := range alert.Annotations {
		fields["annotation."+key] = value
	}

	timestamp := alert.StartsAt
	if timestamp.IsZero() {
		timestamp = time.Now()
	}

	return engine.Event{
		Source:    "prometheus-webhook",
		Timestamp: timestamp,
		Fields:    fields,
	}
}
