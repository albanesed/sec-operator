package source

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/secoperator/sec-operator/internal/engine"
)

func startTestWebhookSource(t *testing.T) (*PrometheusWebhookSource, chan engine.Event) {
	t.Helper()

	eventCh := make(chan engine.Event, 10)
	source := NewPrometheusWebhookSource(":0", eventCh)

	ctx, cancel := context.WithCancel(context.Background())

	if err := source.Start(ctx); err != nil {
		cancel()
		t.Fatalf("failed to start webhook source: %v", err)
	}

	t.Cleanup(func() {
		cancel()
		source.Stop()
	})

	return source, eventCh
}

func buildAlertPayload(alerts []alertmanagerAlert) []byte {
	payload := alertmanagerPayload{Alerts: alerts}
	data, _ := json.Marshal(payload)
	return data
}

func TestPrometheusWebhookConvertsAlert(t *testing.T) {
	source, eventCh := startTestWebhookSource(t)

	startsAt := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	payload := buildAlertPayload([]alertmanagerAlert{
		{
			Status: "firing",
			Labels: map[string]string{
				"alertname": "HighMemoryUsage",
				"severity":  "critical",
				"namespace": "production",
				"instance":  "node-1",
			},
			Annotations: map[string]string{
				"summary": "Memory usage is above 90%",
			},
			StartsAt: startsAt,
		},
	})

	url := "http://" + source.Addr() + "/webhook"
	resp, err := http.Post(url, "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("POST /webhook failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Errorf("status code = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	select {
	case event := <-eventCh:
		if event.Source != "prometheus-webhook" {
			t.Errorf("Source = %q, want %q", event.Source, "prometheus-webhook")
		}
		if !event.Timestamp.Equal(startsAt) {
			t.Errorf("Timestamp = %v, want %v", event.Timestamp, startsAt)
		}
		if got := event.Fields["alertname"]; got != "HighMemoryUsage" {
			t.Errorf("Fields[alertname] = %q, want %q", got, "HighMemoryUsage")
		}
		if got := event.Fields["status"]; got != "firing" {
			t.Errorf("Fields[status] = %q, want %q", got, "firing")
		}
		if got := event.Fields["label.instance"]; got != "node-1" {
			t.Errorf("Fields[label.instance] = %q, want %q", got, "node-1")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for event on channel")
	}
}

func TestPrometheusWebhookMultipleAlerts(t *testing.T) {
	source, eventCh := startTestWebhookSource(t)

	startsAt := time.Date(2025, 3, 1, 12, 0, 0, 0, time.UTC)
	payload := buildAlertPayload([]alertmanagerAlert{
		{Status: "firing", Labels: map[string]string{"alertname": "Alert1"}, StartsAt: startsAt},
		{Status: "firing", Labels: map[string]string{"alertname": "Alert2"}, StartsAt: startsAt},
		{Status: "resolved", Labels: map[string]string{"alertname": "Alert3"}, StartsAt: startsAt},
	})

	url := "http://" + source.Addr() + "/webhook"
	resp, err := http.Post(url, "application/json", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("POST /webhook failed: %v", err)
	}
	defer resp.Body.Close()

	var events []engine.Event
	for i := 0; i < 3; i++ {
		select {
		case event := <-eventCh:
			events = append(events, event)
		case <-time.After(2 * time.Second):
			t.Fatalf("timeout waiting for event %d", i+1)
		}
	}

	if len(events) != 3 {
		t.Fatalf("got %d events, want 3", len(events))
	}
}

func TestPrometheusWebhookInvalidJSON(t *testing.T) {
	source, eventCh := startTestWebhookSource(t)

	url := "http://" + source.Addr() + "/webhook"
	resp, err := http.Post(url, "application/json", bytes.NewReader([]byte("not json")))
	if err != nil {
		t.Fatalf("POST /webhook failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status code = %d, want %d", resp.StatusCode, http.StatusBadRequest)
	}

	select {
	case event := <-eventCh:
		t.Errorf("unexpected event received: %+v", event)
	case <-time.After(100 * time.Millisecond):
	}
}

func TestPrometheusWebhookStopIdempotent(t *testing.T) {
	eventCh := make(chan engine.Event, 10)
	source := NewPrometheusWebhookSource(":0", eventCh)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := source.Start(ctx); err != nil {
		t.Fatalf("failed to start: %v", err)
	}

	source.Stop()
	source.Stop()
}
