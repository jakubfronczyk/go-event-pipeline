// Package config provides configuration for the application.
package config

import (
	"errors"
	"fmt"
	"os"
)

type Config struct {
	DatabaseURL string
	NatsURL     string
	NatsStream  string
	NatsSubject string
}

// Load reads config from env variables.
func Load() (*Config, error) {
	cfg := &Config{
		DatabaseURL: os.Getenv("PRODUCER_DB_URL"),
		NatsURL:     os.Getenv("NATS_URL"),
		NatsStream:  os.Getenv("NATS_STREAM"),
		NatsSubject: os.Getenv("NATS_SUBJECT"),
	}

	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	return cfg, nil
}

// validate returns an error if the config is invalid.
func (c *Config) validate() error {
	if c.DatabaseURL == "" {
		return errors.New("PRODUCER_DB_URL is required")
	}

	if c.NatsURL == "" {
		return errors.New("NATS_URL is required")
	}

	return nil
}

type ConsumerConfig struct {
	DatabaseURL string
	NatsURL     string
	NatsStream  string
	NatsSubject string
}

func LoadConsumer() (*ConsumerConfig, error) {
	cfg := &ConsumerConfig{
		DatabaseURL: os.Getenv("CONSUMER_DB_URL"),
		NatsURL:     os.Getenv("NATS_URL"),
		NatsStream:  os.Getenv("NATS_STREAM"),
		NatsSubject: os.Getenv("NATS_SUBJECT"),
	}
	if cfg.DatabaseURL == "" {
		return nil, errors.New("CONSUMER_DB_URL is required")
	}
	if cfg.NatsURL == "" {
		return nil, errors.New("NATS_URL is required")
	}
	if cfg.NatsStream == "" {
		return nil, errors.New("NATS_STREAM is required")
	}
	return cfg, nil
}
