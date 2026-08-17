package inventory_test

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
)

func TestLuaCompensate_RestoresStockIdempotent(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	svc, err := inventory.NewStockService(rdb)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	_ = svc.SeedStock(ctx, "c", 10)
	_, err = svc.Deduct(ctx, "c", "u1", "ord-1", 1, 1, 600)
	if err != nil {
		t.Fatal(err)
	}
	res, err := svc.Compensate(ctx, "c", "u1", "ord-1", 1)
	if err != nil {
		t.Fatal(err)
	}
	if res.Remaining != 10 {
		t.Fatalf("remaining=%d want 10", res.Remaining)
	}
	_, err = svc.Compensate(ctx, "c", "u1", "ord-1", 1)
	if err != inventory.ErrNoOrder {
		t.Fatalf("want NO_ORDER got %v", err)
	}
	rem, _ := svc.Remaining(ctx, "c")
	if rem != 10 {
		t.Fatalf("double compensate mutated stock: %d", rem)
	}
}
