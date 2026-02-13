package config

import (
	"os"
)

type Config struct {
	ServerPort    string
	KafkaBrokers  []string
	EtcdEndpoints []string
	ServiceName   string
}

// LoadConfig loads configuration from environment variables
func LoadConfig() *Config {
	return &Config{
		ServerPort:    getEnv("SERVER_PORT", "8080"),
		KafkaBrokers:  []string{getEnv("KAFKA_BROKERS", "localhost:9092")},
		EtcdEndpoints: []string{getEnv("ETCD_ENDPOINTS", "localhost:2379")},
		ServiceName:   "ingestion-service",
	}
}

// getEnv gets environment variable with default fallback
func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}