package engine

import (
	"testing"
	"time"
)

func TestExtractMatchFields(t *testing.T) {
	t.Run("map[string]string", func(t *testing.T) {
		params := map[string]any{
			"matchFields": map[string]string{"reason": "BackOff", "type": "Warning"},
		}
		got := extractMatchFields(params)
		if len(got) != 2 {
			t.Fatalf("got %d fields, want 2", len(got))
		}
		if got["reason"] != "BackOff" {
			t.Errorf("reason = %q, want %q", got["reason"], "BackOff")
		}
	})

	t.Run("map[string]any", func(t *testing.T) {
		params := map[string]any{
			"matchFields": map[string]any{"reason": "BackOff"},
		}
		got := extractMatchFields(params)
		if got["reason"] != "BackOff" {
			t.Errorf("reason = %q, want %q", got["reason"], "BackOff")
		}
	})

	t.Run("missing key returns empty", func(t *testing.T) {
		got := extractMatchFields(map[string]any{})
		if len(got) != 0 {
			t.Errorf("got %d fields, want 0", len(got))
		}
	})

	t.Run("nil params returns empty", func(t *testing.T) {
		got := extractMatchFields(nil)
		if len(got) != 0 {
			t.Errorf("got %d fields, want 0", len(got))
		}
	})
}

func TestExtractDuration(t *testing.T) {
	cases := []struct {
		name   string
		params map[string]any
		want   time.Duration
	}{
		{"valid duration", map[string]any{"suppressFor": "10m"}, 10 * time.Minute},
		{"missing key", map[string]any{}, 0},
		{"invalid string", map[string]any{"suppressFor": "not-a-duration"}, 0},
		{"wrong type", map[string]any{"suppressFor": 42}, 0},
		{"nil params", nil, 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractDuration(tc.params, "suppressFor")
			if got != tc.want {
				t.Errorf("got %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBuildCorrelationKey(t *testing.T) {
	event := Event{
		Fields: map[string]string{
			"involvedObject.name": "my-pod",
			"namespace":           "production",
			"reason":              "BackOff",
		},
	}

	t.Run("single field", func(t *testing.T) {
		got := buildCorrelationKey(event, []string{"namespace"})
		if got != "production" {
			t.Errorf("got %q, want %q", got, "production")
		}
	})

	t.Run("multiple fields", func(t *testing.T) {
		got := buildCorrelationKey(event, []string{"involvedObject.name", "namespace"})
		if got != "my-pod|production" {
			t.Errorf("got %q, want %q", got, "my-pod|production")
		}
	})

	t.Run("empty fields returns empty string", func(t *testing.T) {
		got := buildCorrelationKey(event, []string{})
		if got != "" {
			t.Errorf("got %q, want empty", got)
		}
	})

	t.Run("missing field produces empty segment", func(t *testing.T) {
		got := buildCorrelationKey(event, []string{"involvedObject.name", "does-not-exist"})
		if got != "my-pod|" {
			t.Errorf("got %q, want %q", got, "my-pod|")
		}
	})
}
