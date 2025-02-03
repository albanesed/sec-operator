package engine

import (
	"context"
)

type SingleProcessor struct {
	config      RuleConfig
	matchFields map[string]string
}

func NewSingleProcessor(config RuleConfig) *SingleProcessor {
	return &SingleProcessor{
		config:      config,
		matchFields: extractMatchFields(config.Params),
	}
}

func (s *SingleProcessor) ProcessEvent(_ context.Context, event Event) []Action {
	if s.config.SourceFilter != "" && event.Source != s.config.SourceFilter {
		return nil
	}

	if !matchesFields(event, s.matchFields) {
		return nil
	}

	return s.config.Actions
}

func (s *SingleProcessor) Stop() {}
