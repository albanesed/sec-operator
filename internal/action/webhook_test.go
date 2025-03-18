package action

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/secoperator/sec-operator/internal/engine"
)

func newWebhookExecutorForTest(client *http.Client, retryDelay time.Duration) *WebhookExecutor {
	return &WebhookExecutor{
		client:     client,
		retryDelay: retryDelay,
	}
}

func newTestEvent() engine.Event {
	return engine.Event{
		Source: "kubernetes-events",
		Fields: map[string]string{
			"reason":              "BackOff",
			"type":                "Warning",
			"involvedObject.name": "web-pod-1",
			"namespace":           "production",
		},
	}
}

func TestWebhookExecuteSuccess(t *testing.T) {
	var mu sync.Mutex
	var receivedBody string
	var receivedContentType string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		body, _ := io.ReadAll(r.Body)
		receivedBody = string(body)
		receivedContentType = r.Header.Get("Content-Type")

		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	executor := newWebhookExecutorForTest(server.Client(), 0)

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{"url": server.URL},
		Template: `Pod {{ index .Fields "involvedObject.name" }} is {{ index .Fields "reason" }}`,
	}

	err := executor.Execute(context.Background(), action, newTestEvent())
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	expectedBody := "Pod web-pod-1 is BackOff"
	if receivedBody != expectedBody {
		t.Errorf("body = %q, want %q", receivedBody, expectedBody)
	}
	if receivedContentType != "application/json" {
		t.Errorf("Content-Type = %q, want %q", receivedContentType, "application/json")
	}
}

// Server fails the first request (500), succeeds on retry.
func TestWebhookExecuteRetryOnFailure(t *testing.T) {
	var mu sync.Mutex
	var requestCount int

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		requestCount++
		count := requestCount
		mu.Unlock()

		if count == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	executor := newWebhookExecutorForTest(server.Client(), 0)

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{"url": server.URL},
		Template: "test message",
	}

	err := executor.Execute(context.Background(), action, newTestEvent())
	if err != nil {
		t.Fatalf("Execute returned error after retry: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()

	if requestCount != 2 {
		t.Errorf("request count = %d, want 2", requestCount)
	}
}

func TestWebhookExecuteBothAttemptsFail(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	executor := newWebhookExecutorForTest(server.Client(), 0)

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{"url": server.URL},
		Template: "test message",
	}

	err := executor.Execute(context.Background(), action, newTestEvent())
	if err == nil {
		t.Fatal("Execute should return error when both attempts fail")
	}
}

func TestWebhookExecuteMissingURL(t *testing.T) {
	executor := NewWebhookExecutor()

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{},
		Template: "test message",
	}

	err := executor.Execute(context.Background(), action, newTestEvent())
	if err == nil {
		t.Fatal("Execute should return error when URL is missing")
	}
}

func TestWebhookExecuteEmptyTemplate(t *testing.T) {
	var receivedBody string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		receivedBody = string(body)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	executor := newWebhookExecutorForTest(server.Client(), 0)

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{"url": server.URL},
		Template: "",
	}

	err := executor.Execute(context.Background(), action, newTestEvent())
	if err != nil {
		t.Fatalf("Execute returned error: %v", err)
	}

	if receivedBody != "" {
		t.Errorf("body = %q, want empty", receivedBody)
	}
}

func TestWebhookExecuteInvalidTemplate(t *testing.T) {
	executor := NewWebhookExecutor()

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{"url": "http://example.com"},
		Template: "{{ .Invalid | nonexistentFunc }}",
	}

	err := executor.Execute(context.Background(), action, newTestEvent())
	if err == nil {
		t.Fatal("Execute should return error for invalid template")
	}
}

func TestWebhookExecuteContextCancelled(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()

	executor := newWebhookExecutorForTest(server.Client(), 100*time.Millisecond)

	action := engine.Action{
		Type:     "webhook",
		Config:   map[string]string{"url": server.URL},
		Template: "test",
	}

	ctx, cancel := context.WithCancel(context.Background())

	go func() {
		time.Sleep(10 * time.Millisecond)
		cancel()
	}()

	err := executor.Execute(ctx, action, newTestEvent())
	if err == nil {
		t.Fatal("Execute should return error when context is cancelled")
	}
}
