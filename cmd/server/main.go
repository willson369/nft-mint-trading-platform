package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/willson369/nft-mint-trading-platform/internal/chain"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/identity"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/order"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

func main() {
	addr := env("HTTP_ADDR", ":8080")
	redisAddr := env("REDIS_ADDR", "127.0.0.1:6379")
	ideal := policy.Ideal()

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	stock, err := inventory.NewStockService(rdb)
	if err != nil {
		log.Fatal(err)
	}
	broker := mq.NewBroker(ideal.Ops.MQCapacity)
	reg := mint.NewRegistry()
	dir := identity.NewDirectory()
	sim := chain.NewSimulator(ideal.Chain)
	minter := chain.NewMinter(sim, ideal.Chain)
	gate := gateway.NewGateFromPolicy(ideal.Risk)

	svc := order.NewService(ideal, gate, stock, broker, dir, reg, minter)
	svc.StartAsyncPersist(ctx, ideal.Ops.MQWorkers)

	go (&gateway.BlacklistSync{
		Gate: gate, Interval: ideal.Risk.BlacklistRefresh,
		Fetch: func() []string { return nil }, // wire risk mid-platform here
	}).Run(ctx.Done())

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/admin/seed", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			CollectionID string `json:"collectionId"`
			Qty          int64  `json:"qty"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if err := stock.SeedStock(r.Context(), body.CollectionID, body.Qty); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	})
	mux.HandleFunc("/admin/identity", func(w http.ResponseWriter, r *http.Request) {
		var p identity.Profile
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		dir.Upsert(p)
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
	})
	mux.HandleFunc("/v1/mint/place", func(w http.ResponseWriter, r *http.Request) {
		var req order.PlaceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if req.IP == "" {
			req.IP = r.RemoteAddr
		}
		res, err := svc.Place(r.Context(), req)
		if err != nil && (res == nil || res.Reason != "MQ_FULL") {
			http.Error(w, err.Error(), 500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(res)
	})
	mux.HandleFunc("/v1/stats", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"mq":     broker.Stats(),
			"minted": reg.Count(),
			"policy": ideal,
		})
	})
	mux.HandleFunc("/v1/policy", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(ideal)
	})

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("listening on %s redis=%s (ideal policy loaded)", addr, redisAddr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()
	<-ctx.Done()
	shutdown, c := context.WithTimeout(context.Background(), 5*time.Second)
	defer c()
	_ = srv.Shutdown(shutdown)
	broker.Close()
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
