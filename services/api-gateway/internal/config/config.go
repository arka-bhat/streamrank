package config

import "os"

type Config struct {
	ServerPort       string
	QueryServiceURL  string
	RateLimitPerMin  int
	AllowedOrigins   []string
}

func LoadConfig() *Config {
	return &Config{
		ServerPort:       getEnv("SERVER_PORT", "8000"),
		QueryServiceURL:  getEnv("QUERY_SERVICE_URL", "http://localhost:9091"),
		RateLimitPerMin:  100,
		AllowedOrigins:   []string{"http://localhost:3000", "http://localhost:5173"}, // React/Vite defaults
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}