// Package config loads the gateway configuration from a JSON file. Secrets are never in the file: each
// provider names the environment variable that holds its API key, and client keys come from GATEWAY_CLIENT_KEYS.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

type Duration struct{ time.Duration }

func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	d.Duration = v
	return err
}

type Provider struct {
	Name      string            `json:"name"`
	BaseURL   string            `json:"base_url"`    // OpenAI-compatible root, e.g. https://api.groq.com/openai/v1
	APIKeyEnv string            `json:"api_key_env"` // env var holding the key; empty for local servers like Ollama
	Models    map[string]string `json:"models"`      // public model alias -> provider model id
	Timeout   Duration          `json:"timeout"`
}

type Config struct {
	Listen           string     `json:"listen"`
	Providers        []Provider `json:"providers"` // tried in order
	RatePerMinute    int        `json:"rate_per_minute"`
	RateBurst        int        `json:"rate_burst"`
	BreakerThreshold int        `json:"breaker_threshold"`
	BreakerCooldown  Duration   `json:"breaker_cooldown"`
	CacheEntries     int        `json:"cache_entries"`
	CacheTTL         Duration   `json:"cache_ttl"`
	MaxBodyBytes     int64      `json:"max_body_bytes"`

	ClientKeys []string `json:"-"`
}

func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c := &Config{Listen: ":8080", RatePerMinute: 60, RateBurst: 10, BreakerThreshold: 2, CacheEntries: 1000,
		MaxBodyBytes: 1 << 20}
	c.BreakerCooldown.Duration = 30 * time.Second
	c.CacheTTL.Duration = 10 * time.Minute
	if err := json.Unmarshal(raw, c); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	for _, k := range strings.Split(os.Getenv("GATEWAY_CLIENT_KEYS"), ",") {
		if k = strings.TrimSpace(k); k != "" {
			c.ClientKeys = append(c.ClientKeys, k)
		}
	}
	return c, c.Validate()
}

func (c *Config) Validate() error {
	if len(c.Providers) == 0 {
		return errors.New("config: at least one provider is required")
	}
	seen := map[string]bool{}
	for i := range c.Providers {
		p := &c.Providers[i]
		if p.Name == "" || p.BaseURL == "" {
			return fmt.Errorf("config: provider %d needs name and base_url", i)
		}
		if seen[p.Name] {
			return fmt.Errorf("config: duplicate provider %q", p.Name)
		}
		seen[p.Name] = true
		if len(p.Models) == 0 {
			return fmt.Errorf("config: provider %q maps no models", p.Name)
		}
		if p.Timeout.Duration == 0 {
			p.Timeout.Duration = 20 * time.Second
		}
		p.BaseURL = strings.TrimRight(p.BaseURL, "/")
	}
	if c.RatePerMinute <= 0 || c.RateBurst <= 0 {
		return errors.New("config: rate_per_minute and rate_burst must be positive")
	}
	return nil
}
