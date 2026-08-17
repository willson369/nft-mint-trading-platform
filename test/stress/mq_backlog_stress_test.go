package stress_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"sync/atomic"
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

	ideal := policy.Ideal()
	ideal.Risk.InstanceQPS = 1_000_000
	ideal.Risk.UserQPS = 1_000_000
	ideal.Risk.IPQPS = 1_000_000
	ideal.Risk.DeviceQPS = 1_000_000
	// Stress focuses on MQ/stock; skip chain latency.
	ideal.Chain.RequireWalletBound = false
	ideal.Chain.RequireKYC = false

	broker := mq.NewBroker(8192)
	reg := mint.NewRegistry()
	dir := identity.NewDirectory()

	svc := order.NewService(ideal, gateway.NewGateFromPolicy(ideal.Risk), stock, broker, dir, reg, nil)
	broker.StartConsumers(ctx, 4, func(ctx context.Context, msg mq.Message) error {
		time.Sleep(2 * time.Millisecond)
		var p struct {
			OrderID      string `json:"orderId"`
			CollectionID string `json:"collectionId"`
			UserID       string `json:"userId"`
		}
		if err := json.Unmarshal(msg.Body, &p); err != nil {
			return err
		}
		_, err := reg.ConfirmMint(ctx, p.OrderID, p.CollectionID, p.UserID, "")
		return err
	})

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
				IP:           fmt.Sprintf("10.0.%d.%d", i/256, i%256),
				DeviceID:     fmt.Sprintf("dev-%d", i),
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

	if reg.Count() != int(stockQty) {
		t.Fatalf("minted assets=%d want %d", reg.Count(), stockQty)
	}
	rem, _ := stock.Remaining(context.Background(), collection)
	if rem != 0 {
		t.Fatalf("remaining stock=%d", rem)
	}
	t.Logf("final MQ stats: %+v", broker.Stats())
}

func TestMQBacklog_QueueFullCompensates(t *testing.T) {
	mr, _ := miniredis.Run()
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	stock, _ := inventory.NewStockService(rdb)
	ctx := context.Background()
	_ = stock.SeedStock(ctx, "tiny", 50)

	ideal := policy.Ideal()
	ideal.Risk.InstanceQPS = 1_000_000
	ideal.Risk.UserQPS = 1_000_000
	ideal.Risk.IPQPS = 1_000_000
	ideal.Risk.DeviceQPS = 1_000_000
	ideal.Chain.RequireWalletBound = false
	ideal.Chain.RequireKYC = false

	broker := mq.NewBroker(1)
	svc := order.NewService(ideal, gateway.NewGateFromPolicy(ideal.Risk), stock, broker, identity.NewDirectory(), mint.NewRegistry(), nil)

	var mqFull int
	before, _ := stock.Remaining(ctx, "tiny")
	for i := 0; i < 50; i++ {
		res, _ := svc.Place(ctx, order.PlaceRequest{
			CollectionID: "tiny",
			UserID:       fmt.Sprintf("u-%d", i),
			RequestID:    fmt.Sprintf("r-%d", i),
			Qty:          1,
			MaxPerUser:   1,
			Fingerprint:  fmt.Sprintf("f-%d", i),
		})
		if res != nil && res.Reason == "MQ_FULL" {
			mqFull++
		}
	}
	if mqFull == 0 {
		t.Fatalf("expected some MQ_FULL under tiny buffer")
	}
	after, _ := stock.Remaining(ctx, "tiny")
	// Compensated failures return stock; only successfully queued deducts stick.
	st := broker.Stats()
	expectedRemain := before - st.Produced
	if after != expectedRemain {
		t.Fatalf("stock accounting broken: before=%d after=%d produced=%d mqFull=%d", before, after, st.Produced, mqFull)
	}
	t.Logf("MQ_FULL=%d produced=%d remaining=%d (compensated OK)", mqFull, st.Produced, after)
}

func TestGate_BloomBlocksMaliciousMajority(t *testing.T) {
	p := policy.Ideal().Risk
	g := gateway.NewGateFromPolicy(p)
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
	t.Logf("bloom block ratio=%.4f (target >=%.2f)", ratio, policy.Ideal().SLO.TargetBloomBlockPct)
	if ratio < policy.Ideal().SLO.TargetBloomBlockPct {
		t.Fatalf("bloom interception %.2f%% below target", ratio*100)
	}
}

func TestIdealPipeline_ChainMintUnderLoad(t *testing.T) {
	mr, _ := miniredis.Run()
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	stock, _ := inventory.NewStockService(rdb)
	ideal := policy.Ideal()
	ideal.Risk.InstanceQPS = 1_000_000
	ideal.Risk.UserQPS = 100
	ideal.Risk.IPQPS = 1_000_000
	ideal.Risk.DeviceQPS = 1_000_000

	broker := mq.NewBroker(4096)
	reg := mint.NewRegistry()
	dir := identity.NewDirectory()
	sim := chain.NewSimulator(ideal.Chain)
	svc := order.NewService(ideal, gateway.NewGateFromPolicy(ideal.Risk), stock, broker, dir, reg, chain.NewMinter(sim, ideal.Chain))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.StartAsyncPersist(ctx, 8)

	const n = 200
	_ = stock.SeedStock(ctx, "premint", n)
	for i := 0; i < n; i++ {
		dir.Upsert(identity.Profile{
			UserID: fmt.Sprintf("u-%d", i), WalletAddress: fmt.Sprintf("0x%04d", i), KYCPassed: true,
		})
	}
	var okN atomic.Int64
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		i := i
		go func() {
			defer wg.Done()
			res, _ := svc.Place(ctx, order.PlaceRequest{
				CollectionID: "premint",
				UserID:       fmt.Sprintf("u-%d", i),
				RequestID:    fmt.Sprintf("o-%d", i),
				Fingerprint:  fmt.Sprintf("fp-%d", i),
				IP:           fmt.Sprintf("1.2.3.%d", i%200),
				DeviceID:     fmt.Sprintf("d-%d", i),
			})
			if res != nil && res.Accepted {
				okN.Add(1)
			}
		}()
	}
	wg.Wait()
	if okN.Load() != n {
		t.Fatalf("accepted=%d want %d", okN.Load(), n)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		settled := 0
		for i := 0; i < n; i++ {
			if a, ok := reg.GetByOrder(fmt.Sprintf("o-%d", i)); ok && a.TxHash != "" {
				settled++
			}
		}
		if settled == n {
			t.Logf("all %d orders chain-settled", n)
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatal("timeout waiting chain settle")
}
