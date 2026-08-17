package inventory_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
)

func setup(t *testing.T) (*inventory.StockService, *redis.Client, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis: %v", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	svc, err := inventory.NewStockService(rdb)
	if err != nil {
		t.Fatalf("stock service: %v", err)
	}
	t.Cleanup(func() {
		_ = rdb.Close()
		mr.Close()
	})
	return svc, rdb, mr
}

func TestLuaDeduct_NoOversellUnderConcurrency(t *testing.T) {
	svc, _, _ := setup(t)
	ctx := context.Background()
	const stock int64 = 100
	const goroutines = 500
	if err := svc.SeedStock(ctx, "col-1", stock); err != nil {
		t.Fatal(err)
	}

	var okCount, soldOut atomic.Int64
	var wg sync.WaitGroup
	wg.Add(goroutines)
	start := make(chan struct{})
	for i := 0; i < goroutines; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-start
			_, err := svc.Deduct(ctx, "col-1", fmt.Sprintf("u-%d", i), fmt.Sprintf("req-%d", i), 1, 1, 600)
			switch err {
			case nil:
				okCount.Add(1)
			case inventory.ErrSoldOut:
				soldOut.Add(1)
			default:
				t.Errorf("unexpected err: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()

	if okCount.Load() != stock {
		t.Fatalf("oversell/undersell: ok=%d want=%d soldOut=%d", okCount.Load(), stock, soldOut.Load())
	}
	rem, err := svc.Remaining(ctx, "col-1")
	if err != nil {
		t.Fatal(err)
	}
	if rem != 0 {
		t.Fatalf("remaining=%d want 0", rem)
	}
	if soldOut.Load() != goroutines-stock {
		t.Fatalf("soldOut=%d want %d", soldOut.Load(), goroutines-stock)
	}
}

func TestLuaDeduct_PerUserLimit(t *testing.T) {
	svc, _, _ := setup(t)
	ctx := context.Background()
	_ = svc.SeedStock(ctx, "col-2", 10)

	_, err := svc.Deduct(ctx, "col-2", "alice", "r1", 1, 1, 600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.Deduct(ctx, "col-2", "alice", "r2", 1, 1, 600)
	if err != inventory.ErrLimitExceeded {
		t.Fatalf("want LIMIT_EXCEEDED got %v", err)
	}
}

func TestLuaDeduct_IdempotentReplay(t *testing.T) {
	svc, _, _ := setup(t)
	ctx := context.Background()
	_ = svc.SeedStock(ctx, "col-3", 5)

	res, err := svc.Deduct(ctx, "col-3", "bob", "same-req", 1, 2, 600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.Deduct(ctx, "col-3", "bob", "same-req", 1, 2, 600)
	if err != inventory.ErrDuplicate {
		t.Fatalf("want DUPLICATE got %v", err)
	}
	rem, _ := svc.Remaining(ctx, "col-3")
	if rem != 4 || res.Remaining != 4 {
		t.Fatalf("stock mutated on replay: rem=%d", rem)
	}
}

func TestLuaDeduct_HighContentionLatency(t *testing.T) {
	svc, _, _ := setup(t)
	ctx := context.Background()
	const stock int64 = 1000
	_ = svc.SeedStock(ctx, "col-4", stock)

	var wg sync.WaitGroup
	const n = 1000
	wg.Add(n)
	latencies := make([]time.Duration, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-start
			t0 := time.Now()
			_, _ = svc.Deduct(ctx, "col-4", fmt.Sprintf("u-%d", i), fmt.Sprintf("req-%d", i), 1, 1, 600)
			latencies[i] = time.Since(t0)
		}()
	}
	close(start)
	wg.Wait()

	var sum time.Duration
	var max time.Duration
	for _, d := range latencies {
		sum += d
		if d > max {
			max = d
		}
	}
	avg := sum / time.Duration(n)
	t.Logf("lua deduct avg=%s max=%s (target sync path <20ms wall in prod Redis)", avg, max)
	rem, _ := svc.Remaining(ctx, "col-4")
	if rem != 0 {
		t.Fatalf("remaining=%d", rem)
	}
}
