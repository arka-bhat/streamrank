package config

import "os"

type Config struct {
	KafkaBrokers  []string
	ConsumerGroup string
	InputTopic    string
	OutputTopics  OutputTopics
	NumWorkers    int
}

type OutputTopics struct {
	Validated          string
	LapComplete        string
	Alerts             string
	SignificantMoments string
}

func LoadConfig() *Config {
	return &Config{
		KafkaBrokers:  []string{getEnv("KAFKA_BROKERS", "localhost:9092")},
		ConsumerGroup: "event-processor-group",
		InputTopic:    "raw_race_events",
		OutputTopics: OutputTopics{
			Validated:          "validated_race_events",
			LapComplete:        "lap_complete_events",
			Alerts:             "race_alerts",
			SignificantMoments: "significant_moments",
		},
		NumWorkers: 4,
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
