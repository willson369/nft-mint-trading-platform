package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/config"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/handler"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/redisx"
	"github.com/willson369/nft-mint-trading-platform/internal/service"
	"github.com/willson369/nft-mint-trading-platform/internal/ws"
)

func main() {
	cfg := config.Load()

	rdb, err := redisx.New(cfg.RedisAddr)
	if err != nil {
		log.Fatalf("redis: %v", err)
	}
	defer rdb.Close()

	var broker mq.Broker
	if cfg.UseInMemoryMQ {
		log.Println("mq: using in-memory broker (set USE_INMEMORY_MQ=false for Kafka)")
		broker = mq.NewMemoryBroker()
	} else {
		log.Printf("mq: using Kafka brokers=%s", cfg.KafkaBrokers)
		broker = mq.NewKafkaBroker(cfg.KafkaBrokers)
	}
	defer broker.Close()

	hub := ws.NewHub()
	svc := &service.LiveService{
		Redis:        rdb,
		Broker:       broker,
		Hub:          hub,
		TopicDanmaku: cfg.KafkaTopicDanmaku,
		TopicBet:     cfg.KafkaTopicBet,
	}
	if err := svc.StartConsumers(context.Background()); err != nil {
		log.Fatalf("consumers: %v", err)
	}

	rl := gateway.NewRateLimiter(cfg.BetQPSLimit)
	defer rl.Close()
	cb := gateway.NewCircuitBreaker(cfg.CircuitFailThreshold, cfg.CircuitOpenDuration, gateway.StaticOddsFallback)
	betGate := gateway.Middleware(rl, cb)

	api := &handler.API{Svc: svc, Hub: hub, BetGate: betGate, Circuit: cb}
	mux := http.NewServeMux()
	api.Routes(mux)

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           withCORS(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		log.Printf("listening on %s", cfg.HTTPAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		w.Header().Set("Access-Control-Allow-Methods", "GET,POST,OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
