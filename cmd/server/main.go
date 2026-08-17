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
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/order"
)

func main() {
	addr := env("HTTP_ADDR", ":8080")
	redisAddr := env("REDIS_ADDR", "127.0.0.1:6379")

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	stock, err := inventory.NewStockService(rdb)
	if err != nil {
		log.Fatal(err)
	}
	broker := mq.NewBroker(65536)
	reg := mint.NewRegistry()
	svc := &order.Service{
		Gate:     gateway.NewGate(5000, 1_000_000, 0.01),
		Stock:    stock,
		Broker:   broker,
		OrderTTL: 3600,
		Persist: func(ctx context.Context, orderID string, req order.PlaceRequest, _ int64) error {
			_, err := reg.ConfirmMint(ctx, orderID, req.CollectionID, req.UserID)
			return err
		},
	}
	svc.StartAsyncPersist(ctx, 16)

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
	mux.HandleFunc("/v1/mint/place", func(w http.ResponseWriter, r *http.Request) {
		var req order.PlaceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		res, err := svc.Place(r.Context(), req)
		if err != nil && res == nil {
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
		})
	})

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("listening on %s redis=%s", addr, redisAddr)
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
