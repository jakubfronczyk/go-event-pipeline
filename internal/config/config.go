// Package config provides configuration for the application.
package config

import (
	"errors"
	"fmt"
	"os"
)

type Config struct {
	DatabaseURL string
}

// Load reads config from env variables.
func Load() (*Config, error) {
	cfg := &Config{
		DatabaseURL: os.Getenv("PRODUCER_DB_URL"),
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

	return nil
}
