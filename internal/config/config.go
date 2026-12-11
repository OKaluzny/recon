// Package config reads the service configuration from environment
// variables (twelve-factor style). Every variable is listed in
// docs/development.md.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the full runtime configuration.
type Config struct {
	KafkaBrokers []string      // RECON_KAFKA_BROKERS, comma separated
	KafkaTopic   string        // RECON_KAFKA_TOPIC
	KafkaGroup   string        // RECON_KAFKA_GROUP
	PostgresDSN  string        // RECON_POSTGRES_DSN
	HTTPAddr     string        // RECON_HTTP_ADDR
	MatchWindow  time.Duration // RECON_MATCH_WINDOW
	MatchGrace   time.Duration // RECON_MATCH_GRACE
	SweepEvery   time.Duration // RECON_SWEEP_EVERY

	TronURL           string        // RECON_TRON_URL
	TronAPIKey        string        // RECON_TRON_API_KEY
	TronContract      string        // RECON_TRON_CONTRACT
	TronAsset         string        // RECON_TRON_ASSET
	TronAddresses     []string      // RECON_TRON_ADDRESSES, comma separated
	TronConfirmations int64         // RECON_TRON_CONFIRMATIONS
	TronPoll          time.Duration // RECON_TRON_POLL
}

// Load reads the configuration and applies defaults that fit
// deploy/docker-compose.yml.
func Load() (Config, error) {
	c := Config{
		KafkaBrokers: strings.Split(env("RECON_KAFKA_BROKERS", "localhost:9092"), ","),
		KafkaTopic:   env("RECON_KAFKA_TOPIC", "recon.events.v1"),
		KafkaGroup:   env("RECON_KAFKA_GROUP", "recon-matcher"),
		PostgresDSN:  env("RECON_POSTGRES_DSN", "postgres://recon:recon@localhost:5432/recon?sslmode=disable"),
		HTTPAddr:     env("RECON_HTTP_ADDR", ":8080"),

		TronURL:    env("RECON_TRON_URL", "https://api.trongrid.io"),
		TronAPIKey: os.Getenv("RECON_TRON_API_KEY"),
		// USDT on Tron mainnet.
		TronContract: env("RECON_TRON_CONTRACT", "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t"),
		TronAsset:    env("RECON_TRON_ASSET", "USDT"),
	}
	for _, a := range strings.Split(os.Getenv("RECON_TRON_ADDRESSES"), ",") {
		if a = strings.TrimSpace(a); a != "" {
			c.TronAddresses = append(c.TronAddresses, a)
		}
	}
	var err error
	if c.MatchWindow, err = duration("RECON_MATCH_WINDOW", 30*time.Minute); err != nil {
		return Config{}, err
	}
	if c.MatchGrace, err = duration("RECON_MATCH_GRACE", time.Hour); err != nil {
		return Config{}, err
	}
	if c.SweepEvery, err = duration("RECON_SWEEP_EVERY", time.Minute); err != nil {
		return Config{}, err
	}
	if c.TronPoll, err = duration("RECON_TRON_POLL", 3*time.Second); err != nil {
		return Config{}, err
	}
	// Tron finalises a block after about 19 more; 20 leaves a margin.
	c.TronConfirmations = 20
	if v := os.Getenv("RECON_TRON_CONFIRMATIONS"); v != "" {
		if c.TronConfirmations, err = strconv.ParseInt(v, 10, 64); err != nil || c.TronConfirmations < 0 {
			return Config{}, fmt.Errorf("RECON_TRON_CONFIRMATIONS=%q: want a non-negative integer", v)
		}
	}
	return c, nil
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func duration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s=%q: want a positive duration such as 30m", key, v)
	}
	return d, nil
}
