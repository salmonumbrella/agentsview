package config

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDreamConfig(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "fixture-default")
	t.Setenv("FIXTURE_INSIGHTS_KEY", "other-provider")
	t.Setenv("FIXTURE_DREAM_KEY", "")
	cfg := loadMinimalWithConfig(t, map[string]any{})
	opts := cfg.DreamOptions()
	assert.False(t, opts.Enabled)
	assert.Empty(t, opts.APIKey)
	cfg = loadMinimalWithConfig(t, map[string]any{"dream": map[string]any{"enabled": true, "machine": "alpha"}})
	opts = cfg.DreamOptions()
	assert.Equal(t, "fixture-default", opts.APIKey)
	assert.Empty(t, opts.Types)
	assert.InDelta(t, 0.8, opts.Thresholds.Durable, 1e-8)
	cfg = loadMinimalWithConfig(t, map[string]any{
		"insights": map[string]any{"endpoint": "https://example.invalid", "model": "fixture", "api_key_env": "FIXTURE_INSIGHTS_KEY"},
		"dream": map[string]any{
			"enabled": true, "machine": " alpha ", "timezone": "America/New_York",
			"types": []string{"fact", "procedure"}, "api_key_env": "FIXTURE_DREAM_KEY",
			"durable_threshold": 0.0, "type_threshold": 0.5, "contradiction_threshold": 1.0,
		},
	})
	assert.Empty(t, cfg.DreamOptions().APIKey)
	t.Setenv("FIXTURE_DREAM_KEY", "fixture-specific")
	opts = cfg.DreamOptions()
	assert.Equal(t, "fixture-specific", opts.APIKey)
	assert.Equal(t, "alpha", opts.Machine)
	assert.Equal(t, "America/New_York", opts.Location.String())
	assert.Equal(t, []string{"fact", "procedure"}, opts.Types)
	assert.Zero(t, opts.Thresholds.Durable)
	assert.InDelta(t, 0.5, opts.Thresholds.Type, 1e-8)
	assert.InDelta(t, 1.0, opts.Thresholds.Contradiction, 1e-8)
}

func TestDreamInvalidConfig(t *testing.T) {
	tooMany := make([]string, 256)
	for i := range tooMany {
		tooMany[i] = strconv.Itoa(i)
	}
	for _, tc := range []map[string]any{
		{"enabled": true},
		{"enabled": true, "machine": "alpha,beta"},
		{"enabled": true, "machine": "alpha", "api_key_env": " "},
		{"timezone": "Mars/Nowhere"},
		{"durable_threshold": 1.2},
		{"type_threshold": -0.1},
		{"contradiction_threshold": 2.0},
		{"types": []string{"one"}},
		{"types": []string{"one", "one"}},
		{"types": []string{"one", " "}},
		{"types": tooMany},
	} {
		err := loadMinimalErrWithConfig(t, map[string]any{"dream": tc})
		require.ErrorContains(t, err, "[dream]")
	}
}
