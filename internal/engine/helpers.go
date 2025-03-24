package engine

import (
	"strings"
	"time"
)

func matchesFields(event Event, match map[string]string) bool {
	if len(match) == 0 {
		return true
	}
	for key, expected := range match {
		actual, exists := event.Fields[key]
		if !exists || actual != expected {
			return false
		}
	}
	return true
}

// buildCorrelationKey joins field values with "|" to form the grouping key.
// pipe works fine here — k8s names don't allow it, so there's no risk of
// ambiguity when we concatenate field values
func buildCorrelationKey(event Event, fields []string) string {
	if len(fields) == 0 {
		return ""
	}

	parts := make([]string, len(fields))
	for i, field := range fields {
		parts[i] = event.Fields[field]
	}
	return strings.Join(parts, "|")
}

func extractMatchFields(params map[string]any) map[string]string {
	return extractMatchFieldsKey(params, "matchFields")
}

// extractMatchFieldsKey handles two map types: map[string]string (set
// directly in tests) and map[string]any (what you get when controller-runtime
// unmarshals the CRD spec into Params). Sorry for the type switching.
func extractMatchFieldsKey(params map[string]any, key string) map[string]string {
	if params == nil {
		return map[string]string{}
	}

	raw, ok := params[key]
	if !ok {
		return map[string]string{}
	}

	if mf, ok := raw.(map[string]string); ok {
		return mf
	}

	if mf, ok := raw.(map[string]any); ok {
		result := make(map[string]string, len(mf))
		for k, v := range mf {
			if s, ok := v.(string); ok {
				result[k] = s
			}
		}
		return result
	}

	return map[string]string{}
}

func extractThreshold(params map[string]any, key string) int {
	if params == nil {
		return 0
	}

	raw, ok := params[key]
	if !ok {
		return 0
	}

	switch v := raw.(type) {
	case int:
		return v
	case float64:
		return int(v)
	default:
		return 0
	}
}

func extractDuration(params map[string]any, key string) time.Duration {
	if params == nil {
		return 0
	}

	raw, ok := params[key]
	if !ok {
		return 0
	}

	str, ok := raw.(string)
	if !ok {
		return 0
	}

	d, err := time.ParseDuration(str)
	if err != nil {
		return 0
	}
	return d
}
