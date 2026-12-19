package config

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/timeutil"
)

// DreamConfig is an explicit opt-in to sending scoped evidence to OpenAI.
type DreamConfig struct {
	Enabled                bool     `json:"enabled" toml:"enabled"`
	Machine                string   `json:"machine,omitempty" toml:"machine"`
	Timezone               string   `json:"timezone,omitempty" toml:"timezone"`
	APIKeyEnv              string   `json:"api_key_env,omitempty" toml:"api_key_env"`
	Types                  []string `json:"types,omitempty" toml:"types"`
	DurableThreshold       float64  `json:"durable_threshold" toml:"durable_threshold"`
	TypeThreshold          float64  `json:"type_threshold" toml:"type_threshold"`
	ContradictionThreshold float64  `json:"contradiction_threshold" toml:"contradiction_threshold"`
}

func defaultDreamConfig() DreamConfig {
	return DreamConfig{APIKeyEnv: "OPENAI_API_KEY", DurableThreshold: 0.8, TypeThreshold: 0.8, ContradictionThreshold: 0.8}
}

func (c DreamConfig) options() dream.Options {
	opts := dream.Options{
		Enabled: c.Enabled, Machine: c.Machine, Types: c.Types,
		Thresholds: dream.Thresholds{
			Durable: c.DurableThreshold, Type: c.TypeThreshold, Contradiction: c.ContradictionThreshold,
		},
	}
	if c.Timezone == "" {
		opts.Location = time.UTC
	} else if c.Timezone != "Local" {
		opts.Location, _ = time.LoadLocation(c.Timezone)
	}
	return opts
}

func (c DreamConfig) Validate() error {
	if c.Enabled && c.APIKeyEnv == "" {
		return errors.New("[dream] api_key_env must name an OpenAI API key environment variable")
	}
	if err := c.options().Validate(); err != nil {
		return fmt.Errorf("[dream] %w", err)
	}
	return nil
}

// DreamOptions resolves only the named OpenAI credential. Insights and
// embeddings may have been configured for an unrelated provider.
func (c Config) DreamOptions() dream.Options {
	opts := c.Dream.options()
	if opts.Enabled {
		if c.Dream.Timezone == "" {
			opts.Location = timeutil.LocalLocation()
		}
		opts.APIKey = strings.TrimSpace(os.Getenv(c.Dream.APIKeyEnv))
	}
	return opts
}
