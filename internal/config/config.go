package config

import (
	"bufio"
	"fmt"
	"os"
	"strings"
	"time"
)

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	AppPort    string
	AppEnv     string
	AppBaseURL string

	DatabaseURL string

	RedpandaBrokers       []string
	RedpandaTopicPayment  string
	RedpandaConsumerGroup string

	SupabaseURL            string
	SupabaseJWTSecret      string
	SupabaseServiceRoleKey string

	PaymentWebhookSecret string

	TransactionTTL time.Duration
}

// Load reads configuration from optional .env file and environment variables.
func Load() (*Config, error) {
	loadDotEnv(".env")

	cfg := &Config{
		AppPort:                getEnv("APP_PORT", "8080"),
		AppEnv:                 getEnv("APP_ENV", "development"),
		AppBaseURL:             strings.TrimRight(getEnv("APP_BASE_URL", "http://localhost:8080"), "/"),
		DatabaseURL:            getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/nocturnlearn_payment?sslmode=disable"),
		RedpandaBrokers:        splitCSV(getEnv("REDPANDA_BROKERS", "localhost:9092")),
		RedpandaTopicPayment:   getEnv("REDPANDA_TOPIC_PAYMENT", "nocturnlearn.payment.events"),
		RedpandaConsumerGroup:  getEnv("REDPANDA_CONSUMER_GROUP", "nocturnlearn-enrollment-sync"),
		SupabaseURL:            strings.TrimRight(getEnv("SUPABASE_URL", ""), "/"),
		SupabaseJWTSecret:      getEnv("SUPABASE_JWT_SECRET", ""),
		SupabaseServiceRoleKey: getEnv("SUPABASE_SERVICE_ROLE_KEY", ""),
		PaymentWebhookSecret:   getEnv("PAYMENT_WEBHOOK_SECRET", ""),
		TransactionTTL:         24 * time.Hour,
	}

	if len(cfg.RedpandaBrokers) == 0 {
		return nil, fmt.Errorf("REDPANDA_BROKERS must contain at least one broker")
	}
	if cfg.RedpandaTopicPayment == "" {
		return nil, fmt.Errorf("REDPANDA_TOPIC_PAYMENT is required")
	}

	return cfg, nil
}

// IsDevelopment returns true when running in local/development mode.
func (c *Config) IsDevelopment() bool {
	return strings.EqualFold(c.AppEnv, "development") || strings.EqualFold(c.AppEnv, "local")
}

func getEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok && strings.TrimSpace(val) != "" {
		return strings.TrimSpace(val)
	}
	return fallback
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key := strings.TrimSpace(k)
		val := strings.Trim(strings.TrimSpace(v), `"'`)
		if key != "" && os.Getenv(key) == "" {
			_ = os.Setenv(key, val)
		}
	}
}
