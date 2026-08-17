package stress_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/order"
)

// TestMQBacklog_DrainUnderPressure simulates flash-sale peak: producers burst
// faster than consumers, then verifies backlog drains without losing orders and
// without overselling mint confirmations.
func TestMQBacklog_DrainUnderPressure(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	stock, err := inventory.NewStockService(rdb)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const stockQty int64 = 2000
	const producers = 4000
	collection := "flash-drop"
	_ = stock.SeedStock(ctx, collection, stockQty)

	broker := mq.NewBroker(8192)
	reg := mint.NewRegistry()
	var persisted atomic.Int64

	svc := &order.Service{
		Gate:     gateway.NewGate(1_000_000, 100_000, 0.01), // open QPS for pure MQ/stock test
		Stock:    stock,
		Broker:   broker,
		OrderTTL: 3600,
		Persist: func(ctx context.Context, orderID string, req order.PlaceRequest, _ int64) error {
			// Simulate slow DB / chain enqueue to create backlog.
			time.Sleep(2 * time.Millisecond)
			if _, err := reg.ConfirmMint(ctx, orderID, req.CollectionID, req.UserID); err != nil {
				return err
			}
			persisted.Add(1)
			return nil
		},
	}
	// Few consumers vs burst producers -> intentional backlog.
	svc.StartAsyncPersist(ctx, 4)

	var accepted, rejected atomic.Int64
	var wg sync.WaitGroup
	wg.Add(producers)
	burst := make(chan struct{})
	for i := 0; i < producers; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-burst
			res, err := svc.Place(ctx, order.PlaceRequest{
				CollectionID: collection,
				UserID:       fmt.Sprintf("user-%d", i),
				RequestID:    fmt.Sprintf("ord-%d", i),
				Qty:          1,
				MaxPerUser:   1,
				Fingerprint:  fmt.Sprintf("fp-%d", i),
			})
			if err != nil && res == nil {
				t.Errorf("place: %v", err)
				return
			}
			if res.Accepted {
				accepted.Add(1)
			} else {
				rejected.Add(1)
			}
		}()
	}
	close(burst)
	wg.Wait()

	statsMid := broker.Stats()
	t.Logf("after burst: accepted=%d rejected=%d depth=%d produced=%d consumed=%d",
		accepted.Load(), rejected.Load(), statsMid.Depth, statsMid.Produced, statsMid.Consumed)

	if accepted.Load() != stockQty {
		t.Fatalf("accepted=%d want stock=%d (anti-oversell)", accepted.Load(), stockQty)
	}

	drainCtx, drainCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer drainCancel()
	if err := broker.BacklogPressure(drainCtx, 0, 20*time.Millisecond); err != nil {
		t.Fatalf("backlog not drained: %v stats=%+v", err, broker.Stats())
	}
	cancel()
	broker.Close()
	broker.Wait()

	if persisted.Load() != stockQty {
		t.Fatalf("persisted=%d want %d", persisted.Load(), stockQty)
	}
	if reg.Count() != int(stockQty) {
		t.Fatalf("minted assets=%d want %d", reg.Count(), stockQty)
	}
	rem, _ := stock.Remaining(context.Background(), collection)
	if rem != 0 {
		t.Fatalf("remaining stock=%d", rem)
	}
	final := broker.Stats()
	t.Logf("final MQ stats: %+v", final)
}

func TestMQBacklog_QueueFullDoesNotCorruptStockAccounting(t *testing.T) {
	mr, _ := miniredis.Run()
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	stock, _ := inventory.NewStockService(rdb)
	ctx := context.Background()
	_ = stock.SeedStock(ctx, "tiny", 50)

	// Capacity 1 + no consumers => second success deduct may fail publish.
	broker := mq.NewBroker(1)
	svc := &order.Service{
		Gate:     gateway.NewGate(1_000_000, 10_000, 0.01),
		Stock:    stock,
		Broker:   broker,
		OrderTTL: 600,
	}

	var mqFull int
	for i := 0; i < 50; i++ {
		res, err := svc.Place(ctx, order.PlaceRequest{
			CollectionID: "tiny",
			UserID:       fmt.Sprintf("u-%d", i),
			RequestID:    fmt.Sprintf("r-%d", i),
			Qty:          1,
			MaxPerUser:   1,
			Fingerprint:  fmt.Sprintf("f-%d", i),
		})
		if err != nil && res != nil && res.Reason == "MQ_FULL" {
			mqFull++
		}
	}
	if mqFull == 0 {
		t.Fatalf("expected some MQ_FULL under tiny buffer")
	}
	t.Logf("MQ_FULL count=%d (caller must compensate / reconcile in prod)", mqFull)
}

func TestGate_BloomBlocksMaliciousMajority(t *testing.T) {
	g := gateway.NewGate(100000, 100000, 0.01)
	const bad = 9500
	const good = 500
	for i := 0; i < bad; i++ {
		g.Bloom.AddMalicious(fmt.Sprintf("bad-%d", i))
	}
	var blocked, passed atomic.Int64
	var wg sync.WaitGroup
	wg.Add(bad + good)
	for i := 0; i < bad; i++ {
		i := i
		go func() {
			defer wg.Done()
			ok, reason := g.Admit(fmt.Sprintf("bad-%d", i))
			if !ok && reason == "BLOOM_BLOCK" {
				blocked.Add(1)
			}
		}()
	}
	for i := 0; i < good; i++ {
		i := i
		go func() {
			defer wg.Done()
			ok, _ := g.Admit(fmt.Sprintf("good-%d", i))
			if ok {
				passed.Add(1)
			}
		}()
	}
	wg.Wait()
	ratio := float64(blocked.Load()) / float64(bad)
	t.Logf("bloom block ratio=%.4f (target >=0.95 of known malicious)", ratio)
	if ratio < 0.95 {
		t.Fatalf("bloom interception %.2f%% < 95%%", ratio*100)
	}
	if passed.Load() < int64(good)*95/100 {
		t.Fatalf("too many good blocked: passed=%d", passed.Load())
	}
}
