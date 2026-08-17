package order_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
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

func newIdealSvc(t *testing.T) (*order.Service, *inventory.StockService, *mq.Broker, *mint.Registry, context.CancelFunc) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(mr.Close)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	stock, err := inventory.NewStockService(rdb)
	if err != nil {
		t.Fatal(err)
	}
	ideal := policy.Ideal()
	ideal.Risk.InstanceQPS = 1_000_000
	broker := mq.NewBroker(ideal.Ops.MQCapacity)
	reg := mint.NewRegistry()
	dir := identity.NewDirectory()
	dir.Upsert(identity.Profile{UserID: "alice", WalletAddress: "0xalice", KYCPassed: true})
	sim := chain.NewSimulator(ideal.Chain)
	svc := order.NewService(ideal, gateway.NewGateFromPolicy(ideal.Risk), stock, broker, dir, reg, chain.NewMinter(sim, ideal.Chain))
	ctx, cancel := context.WithCancel(context.Background())
	svc.StartAsyncPersist(ctx, 4)
	t.Cleanup(func() {
		cancel()
		broker.Close()
		broker.Wait()
	})
	return svc, stock, broker, reg, cancel
}

func TestPlace_RequiresKYCAndWallet(t *testing.T) {
	svc, stock, _, _, _ := newIdealSvc(t)
	ctx := context.Background()
	_ = stock.SeedStock(ctx, "drop", 5)
	res, _ := svc.Place(ctx, order.PlaceRequest{
		CollectionID: "drop", UserID: "stranger", RequestID: "r1",
		Fingerprint: "fp", Qty: 1,
	})
	if res.Accepted || res.Reason != "WALLET_NOT_BOUND" {
		t.Fatalf("want WALLET_NOT_BOUND got %+v", res)
	}
}

func TestPlace_EndToEndChainSettle(t *testing.T) {
	svc, stock, broker, reg, cancel := newIdealSvc(t)
	ctx := context.Background()
	_ = stock.SeedStock(ctx, "drop", 5)
	res, err := svc.Place(ctx, order.PlaceRequest{
		CollectionID: "drop", UserID: "alice", RequestID: "ord-e2e",
		Fingerprint: "fp-a", Qty: 1, IP: "1.1.1.1", DeviceID: "d1",
	})
	if err != nil || !res.Accepted {
		t.Fatalf("place failed: %+v err=%v", res, err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if a, ok := reg.GetByOrder("ord-e2e"); ok && a.TxHash != "" {
			cancel()
			_ = broker.BacklogPressure(context.Background(), 0, 10*time.Millisecond)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("chain tx hash not attached in time")
}

func TestPlace_MQFullCompensatesStock(t *testing.T) {
	mr, _ := miniredis.Run()
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	stock, _ := inventory.NewStockService(rdb)
	ideal := policy.Ideal()
	ideal.Risk.InstanceQPS = 1_000_000
	broker := mq.NewBroker(1) // tiny
	reg := mint.NewRegistry()
	dir := identity.NewDirectory()
	dir.Upsert(identity.Profile{UserID: "alice", WalletAddress: "0xalice", KYCPassed: true})
	svc := order.NewService(ideal, gateway.NewGateFromPolicy(ideal.Risk), stock, broker, dir, reg, nil)
	ctx := context.Background()
	_ = stock.SeedStock(ctx, "tiny", 10)

	// Fill buffer without consumers.
	_, _ = svc.Place(ctx, order.PlaceRequest{CollectionID: "tiny", UserID: "alice", RequestID: "a", Fingerprint: "f1", Qty: 1})
	// Second user to avoid limit — need another identity
	dir.Upsert(identity.Profile{UserID: "bob", WalletAddress: "0xbob", KYCPassed: true})
	res, err := svc.Place(ctx, order.PlaceRequest{CollectionID: "tiny", UserID: "bob", RequestID: "b", Fingerprint: "f2", Qty: 1})
	if res == nil || res.Reason != "MQ_FULL" {
		t.Fatalf("want MQ_FULL got %+v err=%v", res, err)
	}
	rem, _ := stock.Remaining(ctx, "tiny")
	// First may have consumed 1 into MQ buffer; bob compensated back.
	if rem < 8 || rem > 9 {
		t.Fatalf("unexpected remaining after compensate path: %d", rem)
	}
}
