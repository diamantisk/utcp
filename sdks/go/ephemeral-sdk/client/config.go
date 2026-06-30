package client

import (
	"errors"
	"time"
)

// Config holds client configuration
type Config struct {
	Endpoint          string
	SessionID         string
	TenantID          string
	JWTToken          string
	APIKey            string
	UseTLS            bool
	Transport         string // "grpc" or "websocket"
	HeartbeatInterval time.Duration
	ConnectTimeout    time.Duration
	ToolPrefix        string
}

// NewConfig creates a default configuration
func NewConfig() *Config {
	return &Config{
		Endpoint:          "127.0.0.1:50053",
		UseTLS:            false,
		Transport:         "grpc",
		HeartbeatInterval: 30 * time.Second,
		ConnectTimeout:    10 * time.Second,
		ToolPrefix:        "local",
	}
}

// Validate validates the configuration
func (c *Config) Validate() error {
	if c.Endpoint == "" {
		return errors.New("endpoint is required")
	}

	if c.JWTToken == "" && c.APIKey == "" {
		return errors.New("authentication required (JWT token or API key)")
	}

	if c.SessionID == "" && c.TenantID == "" {
		return errors.New("scope required (session ID or tenant ID)")
	}

	return nil
}

func (c *Config) getAuthToken() string {
	if c.JWTToken != "" {
		return c.JWTToken
	}
	return c.APIKey
}
