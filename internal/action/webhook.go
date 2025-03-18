package action

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"text/template"
	"time"

	"github.com/secoperator/sec-operator/internal/engine"
)

// WebhookExecutor sends HTTP POST requests when an action triggers.
// Renders the action template with the trigger event and posts to the configured URL.
// Retries once on failure.
type WebhookExecutor struct {
	client     *http.Client
	retryDelay time.Duration
}

func NewWebhookExecutor() *WebhookExecutor {
	return &WebhookExecutor{
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
		retryDelay: 2 * time.Second,
	}
}

// Execute renders the template and POSTs to the webhook URL. Retries once on failure.
func (w *WebhookExecutor) Execute(ctx context.Context, action engine.Action, triggerEvent engine.Event) error {
	url := action.Config["url"]
	if url == "" {
		return fmt.Errorf("missing url in action config")
	}

	body, err := renderTemplate(action.Template, triggerEvent)
	if err != nil {
		return fmt.Errorf("rendering template: %w", err)
	}

	err = w.doPost(ctx, url, body)
	if err == nil {
		return nil
	}

	slog.Warn("webhook: first attempt failed, retrying",
		"url", url,
		"error", err,
	)

	select {
	case <-ctx.Done():
		return fmt.Errorf("retry cancelled: %w", ctx.Err())
	case <-time.After(w.retryDelay):
	}

	err = w.doPost(ctx, url, body)
	if err != nil {
		return fmt.Errorf("both attempts failed: %w", err)
	}

	slog.Info("webhook: retry succeeded", "url", url)
	return nil
}

func (w *WebhookExecutor) doPost(ctx context.Context, url string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	resp, err := w.client.Do(req)
	if err != nil {
		return fmt.Errorf("webhook.doPost: request failed: %w", err)
	}
	defer resp.Body.Close()

	// drain body to enable connection reuse
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	return nil
}

func renderTemplate(tmplStr string, event engine.Event) ([]byte, error) {
	if tmplStr == "" {
		return []byte{}, nil
	}

	tmpl, err := template.New("action").Parse(tmplStr)
	if err != nil {
		return nil, fmt.Errorf("template parse error: %w", err)
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, event); err != nil {
		return nil, fmt.Errorf("template execution failed: %w", err)
	}

	return buf.Bytes(), nil
}
