package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/willson369/nft-mint-trading-platform/internal/catalog"
	"github.com/willson369/nft-mint-trading-platform/internal/chain"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/httpapi"
	"github.com/willson369/nft-mint-trading-platform/internal/identity"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/lock"
	"github.com/willson369/nft-mint-trading-platform/internal/market"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/order"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
	"github.com/willson369/nft-mint-trading-platform/internal/reconcile"
	"github.com/willson369/nft-mint-trading-platform/internal/settle"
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
	dlock, err := lock.New(rdb)
	if err != nil {
		log.Fatal(err)
	}

	broker := mq.NewBroker(ideal.Ops.MQCapacity)
	reg := mint.NewRegistry()
	dir := identity.NewDirectory()
	cat := catalog.NewStore()
	sim := chain.NewSimulator(ideal.Chain)
	minter := chain.NewMinter(sim, ideal.Chain)
	gate := gateway.NewGateFromPolicy(ideal.Risk)

	orders := order.NewService(ideal, gate, stock, broker, dir, reg, minter)
	orders.Catalog = cat
	orders.StartAsyncPersist(ctx, ideal.Ops.MQWorkers)

	mkt := market.NewService(ideal, reg, dir, gate, dlock)
	sw := &settle.Worker{Policy: ideal.Chain, Reg: reg, Minter: minter, Log: log.Default()}
	go sw.Loop(ctx)

	chk := &reconcile.Checker{
		Policy: ideal.Ops, Stock: stock, Reg: reg, Broker: broker, Catalog: cat, Log: log.Default(),
	}
	go chk.Loop(ctx, nil)

	go (&gateway.BlacklistSync{
		Gate: gate, Interval: ideal.Risk.BlacklistRefresh,
		Fetch: func() []string { return nil },
	}).Run(ctx.Done())

	api := &httpapi.API{
		Policy:    ideal,
		Catalog:   cat,
		Stock:     stock,
		Orders:    orders,
		Market:    mkt,
		Identity:  dir,
		Registry:  reg,
		Broker:    broker,
		Gate:      gate,
		Settle:    sw,
		Reconcile: chk,
	}

	srv := &http.Server{Addr: addr, Handler: api.Handler(), ReadHeaderTimeout: 5 * time.Second}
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
