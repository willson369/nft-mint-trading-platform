package config

import (
	"os"
	"strconv"
	"time"
)

type Config struct {
	HTTPAddr            string
	RedisAddr           string
	KafkaBrokers        string
	KafkaTopicDanmaku   string
	KafkaTopicBet       string
	BetQPSLimit         int
	CircuitFailThreshold int
	CircuitOpenDuration time.Duration
	UseInMemoryMQ       bool
}

func Load() Config {
	return Config{
		HTTPAddr:             getenv("HTTP_ADDR", ":8080"),
		RedisAddr:            getenv("REDIS_ADDR", "127.0.0.1:6379"),
		KafkaBrokers:         getenv("KAFKA_BROKERS", "127.0.0.1:9092"),
		KafkaTopicDanmaku:    getenv("KAFKA_TOPIC_DANMAKU", "live.danmaku"),
		KafkaTopicBet:        getenv("KAFKA_TOPIC_BET", "live.bet"),
		BetQPSLimit:          getenvInt("BET_QPS_LIMIT", 100),
		CircuitFailThreshold: getenvInt("CIRCUIT_FAIL_THRESHOLD", 20),
		CircuitOpenDuration:  time.Duration(getenvInt("CIRCUIT_OPEN_SECONDS", 5)) * time.Second,
		UseInMemoryMQ:        getenv("USE_INMEMORY_MQ", "true") == "true",
	}
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func getenvInt(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}
