// Package config loads and validates the gateway configuration file.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"
)

// Config is the whole gateway configuration.
type Config struct {
	Listen          string        `yaml:"listen"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	MaxBodyBytes    int64         `yaml:"max_body_bytes"`
	LogLevel        string        `yaml:"log_level"`
	// AdminListen, when set, serves /metrics and health endpoints on a
	// separate address instead of the main one.
	AdminListen string `yaml:"admin_listen"`
	// RecordDir, when set, saves every chat completion request as received,
	// one JSON file each, for replay with cmd/qkreplay. Recordings contain
	// prompts and file contents: local measurement only.
	RecordDir string `yaml:"record_dir"`

	HealthCheck HealthCheck `yaml:"health_check"`
	Cache       Cache       `yaml:"cache"`
	Database    Database    `yaml:"database"`
	Auth        Auth        `yaml:"auth"`
	Usage       Usage       `yaml:"usage"`
	Events      Events      `yaml:"events"`
	Tracing     Tracing     `yaml:"tracing"`

	Backends []Backend `yaml:"backends"`
	Models   []Model   `yaml:"models"`
}

// HealthCheck configures active probing of backends.
type HealthCheck struct {
	Disabled           bool          `yaml:"disabled"`
	Interval           time.Duration `yaml:"interval"`
	Timeout            time.Duration `yaml:"timeout"`
	UnhealthyThreshold int           `yaml:"unhealthy_threshold"`
}

// Database configures PostgreSQL. Without a URL the gateway runs without
// persistence: keys come from the file and usage only goes to logs and metrics.
type Database struct {
	URL            string `yaml:"url"`
	MigrateOnStart bool   `yaml:"migrate_on_start"`
}

// Auth configures API keys. With a database, keys live in the api_keys table
// and Keys must be empty. Without a database and without keys, the gateway
// is open to anyone who can reach it.
type Auth struct {
	// CacheTTL bounds how long a revoked key keeps working.
	CacheTTL time.Duration `yaml:"cache_ttl"`
	Keys     []StaticKey   `yaml:"keys"`
}

// StaticKey is a key defined in the configuration. The key itself is read
// from an environment variable so that it never sits in the file.
type StaticKey struct {
	Name            string `yaml:"name"`
	KeyEnv          string `yaml:"key_env"`
	RPM             int    `yaml:"rpm"`
	DailyTokenQuota int64  `yaml:"daily_token_quota"`
}

// Usage configures the batched usage writer.
type Usage struct {
	QueueSize     int           `yaml:"queue_size"`
	BatchSize     int           `yaml:"batch_size"`
	Writers       int           `yaml:"writers"`
	FlushInterval time.Duration `yaml:"flush_interval"`
}

// Events configures publication of usage and audit events to NATS
// JetStream through the outbox table. It requires a database.
type Events struct {
	NATSURL       string        `yaml:"nats_url"`
	RelayInterval time.Duration `yaml:"relay_interval"`
	BatchSize     int           `yaml:"batch_size"`
}

// Tracing configures OpenTelemetry. Without an endpoint no spans are
// exported.
type Tracing struct {
	// OTLPEndpoint is the full OTLP/HTTP traces URL, for example
	// http://jaeger:4318/v1/traces.
	OTLPEndpoint string  `yaml:"otlp_endpoint"`
	ServiceName  string  `yaml:"service_name"`
	SampleRatio  float64 `yaml:"sample_ratio"`
}

// Cache configures the response cache for deterministic requests.
type Cache struct {
	Enabled       bool          `yaml:"enabled"`
	MaxEntries    int           `yaml:"max_entries"`
	MaxEntryBytes int           `yaml:"max_entry_bytes"`
	TTL           time.Duration `yaml:"ttl"`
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

	// MaxConcurrent caps simultaneous requests to this backend (0: no cap).
	// A local engine that serves one request at a time should set 1.
	MaxConcurrent int `yaml:"max_concurrent"`
	// QueueTimeout is how long a request may wait for a free slot when every
	// target of its model is busy.
	QueueTimeout time.Duration `yaml:"queue_timeout"`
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

var envRef = regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`)

// expandEnv replaces ${NAME} with the value of the environment variable NAME.
// Only the braced form is expanded, so a lone $ in a value is left alone.
func expandEnv(data []byte) []byte {
	return envRef.ReplaceAllFunc(data, func(m []byte) []byte {
		return []byte(os.Getenv(string(m[2 : len(m)-1])))
	})
}

// Parse expands ${VAR} references, decodes YAML, applies defaults and
// validates the result.
func Parse(data []byte) (*Config, error) {
	data = expandEnv(data)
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
	if c.HealthCheck.Interval == 0 {
		c.HealthCheck.Interval = 10 * time.Second
	}
	if c.HealthCheck.Timeout == 0 {
		c.HealthCheck.Timeout = 2 * time.Second
	}
	if c.HealthCheck.UnhealthyThreshold == 0 {
		c.HealthCheck.UnhealthyThreshold = 3
	}
	if c.Auth.CacheTTL == 0 {
		c.Auth.CacheTTL = 30 * time.Second
	}
	if c.Usage.QueueSize == 0 {
		c.Usage.QueueSize = 10_000
	}
	if c.Usage.BatchSize == 0 {
		c.Usage.BatchSize = 500
	}
	if c.Usage.Writers == 0 {
		c.Usage.Writers = 2
	}
	if c.Usage.FlushInterval == 0 {
		c.Usage.FlushInterval = time.Second
	}
	if c.Events.RelayInterval == 0 {
		c.Events.RelayInterval = 500 * time.Millisecond
	}
	if c.Events.BatchSize == 0 {
		c.Events.BatchSize = 500
	}
	if c.Tracing.ServiceName == "" {
		c.Tracing.ServiceName = "switchyard"
	}
	if c.Tracing.SampleRatio == 0 {
		c.Tracing.SampleRatio = 1
	}
	if c.Cache.MaxEntries == 0 {
		c.Cache.MaxEntries = 1000
	}
	if c.Cache.MaxEntryBytes == 0 {
		c.Cache.MaxEntryBytes = 1 << 20
	}
	if c.Cache.TTL == 0 {
		c.Cache.TTL = 5 * time.Minute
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
		if b.QueueTimeout == 0 {
			b.QueueTimeout = 30 * time.Second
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
	if c.Database.URL != "" && len(c.Auth.Keys) > 0 {
		errs = append(errs, errors.New("config: auth.keys cannot be used with a database; create keys with `switchyard keys create`"))
	}
	if c.Events.NATSURL != "" && c.Database.URL == "" {
		errs = append(errs, errors.New("config: events need a database (they go through the outbox table)"))
	}
	for _, k := range c.Auth.Keys {
		if k.Name == "" || k.KeyEnv == "" {
			errs = append(errs, errors.New("config: auth key needs name and key_env"))
		}
	}
	return errors.Join(errs...)
}
