// Package config loads and validates the gateway configuration file.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the whole gateway configuration.
type Config struct {
	Listen          string        `yaml:"listen"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	MaxBodyBytes    int64         `yaml:"max_body_bytes"`
	LogLevel        string        `yaml:"log_level"`

	Backends []Backend `yaml:"backends"`
	Models   []Model   `yaml:"models"`
}

// Backend is one OpenAI-compatible inference server.
type Backend struct {
	Name string `yaml:"name"`
	// BaseURL includes the API prefix, for example http://localhost:8081/v1.
	BaseURL string `yaml:"base_url"`
	// APIKeyEnv names an environment variable holding the upstream key, if any.
	APIKeyEnv string `yaml:"api_key_env"`

	ConnectTimeout   time.Duration `yaml:"connect_timeout"`
	FirstByteTimeout time.Duration `yaml:"first_byte_timeout"`
	IdleTimeout      time.Duration `yaml:"idle_timeout"`
	RequestTimeout   time.Duration `yaml:"request_timeout"`

	// StreamUsage asks the backend for a final usage chunk on streams
	// (stream_options.include_usage). Defaults to true.
	StreamUsage *bool `yaml:"stream_usage"`
}

// Model maps a public model name to an ordered list of targets.
type Model struct {
	Name    string   `yaml:"name"`
	Targets []Target `yaml:"targets"`
}

// Target is a backend and the model name that backend expects.
type Target struct {
	Backend string `yaml:"backend"`
	Model   string `yaml:"model"`
}

// WantsStreamUsage reports whether include_usage should be requested upstream.
func (b Backend) WantsStreamUsage() bool {
	return b.StreamUsage == nil || *b.StreamUsage
}

// Load reads a YAML file, applies defaults and validates the result.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(data)
}

// Parse decodes YAML, applies defaults and validates the result.
func Parse(data []byte) (*Config, error) {
	var c Config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	c.applyDefaults()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) applyDefaults() {
	if c.Listen == "" {
		c.Listen = ":4000"
	}
	if c.ShutdownTimeout == 0 {
		c.ShutdownTimeout = 30 * time.Second
	}
	if c.MaxBodyBytes == 0 {
		c.MaxBodyBytes = 4 << 20
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	for i := range c.Backends {
		b := &c.Backends[i]
		if b.ConnectTimeout == 0 {
			b.ConnectTimeout = 5 * time.Second
		}
		if b.FirstByteTimeout == 0 {
			// CPU inference can spend a long time on prompt processing.
			b.FirstByteTimeout = 120 * time.Second
		}
		if b.IdleTimeout == 0 {
			b.IdleTimeout = 60 * time.Second
		}
		if b.RequestTimeout == 0 {
			b.RequestTimeout = 10 * time.Minute
		}
	}
}

// Validate checks references between models and backends.
func (c *Config) Validate() error {
	var errs []error
	backends := map[string]bool{}
	for _, b := range c.Backends {
		switch {
		case b.Name == "":
			errs = append(errs, errors.New("config: backend without name"))
		case backends[b.Name]:
			errs = append(errs, fmt.Errorf("config: duplicate backend %q", b.Name))
		case b.BaseURL == "":
			errs = append(errs, fmt.Errorf("config: backend %q has no base_url", b.Name))
		}
		backends[b.Name] = true
	}
	if len(c.Backends) == 0 {
		errs = append(errs, errors.New("config: no backends"))
	}
	models := map[string]bool{}
	for _, m := range c.Models {
		if m.Name == "" {
			errs = append(errs, errors.New("config: model without name"))
			continue
		}
		if models[m.Name] {
			errs = append(errs, fmt.Errorf("config: duplicate model %q", m.Name))
		}
		models[m.Name] = true
		if len(m.Targets) == 0 {
			errs = append(errs, fmt.Errorf("config: model %q has no targets", m.Name))
		}
		for _, t := range m.Targets {
			if !backends[t.Backend] {
				errs = append(errs, fmt.Errorf("config: model %q targets unknown backend %q", m.Name, t.Backend))
			}
			if t.Model == "" {
				errs = append(errs, fmt.Errorf("config: model %q has a target without upstream model", m.Name))
			}
		}
	}
	if len(c.Models) == 0 {
		errs = append(errs, errors.New("config: no models"))
	}
	return errors.Join(errs...)
}
