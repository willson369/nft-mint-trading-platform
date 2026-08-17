package market_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/willson369/nft-mint-trading-platform/internal/chain"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/identity"
	"github.com/willson369/nft-mint-trading-platform/internal/lock"
	"github.com/willson369/nft-mint-trading-platform/internal/market"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
	"github.com/willson369/nft-mint-trading-platform/internal/settle"
)

func TestSecondaryMarket_MatchAndBatchSettle(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	lk, err := lock.New(rdb)
	if err != nil {
		t.Fatal(err)
	}

	ideal := policy.Ideal()
	ideal.Risk.InstanceQPS = 1_000_000
	ideal.Risk.UserQPS = 1_000_000
	ideal.Risk.IPQPS = 1_000_000
	ideal.Risk.DeviceQPS = 1_000_000

	reg := mint.NewRegistry()
	dir := identity.NewDirectory()
	dir.Upsert(identity.Profile{UserID: "alice", WalletAddress: "0xalice", KYCPassed: true})
	dir.Upsert(identity.Profile{UserID: "bob", WalletAddress: "0xbob", KYCPassed: true})
	gate := gateway.NewGateFromPolicy(ideal.Risk)
	svc := market.NewService(ideal, reg, dir, gate, lk)

	ctx := context.Background()
	asset, err := reg.ConfirmMint(ctx, "ord-1", "drop", "alice", "0xalice")
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.AttachTxHash("ord-1", "0xmint"); err != nil {
		t.Fatal(err)
	}

	_, err = svc.ListAsset("alice", "ord-1", "1000000000000000000")
	if err != nil {
		t.Fatal(err)
	}
	tr, err := svc.Buy(ctx, market.BuyRequest{ListingID: svc.OpenListings()[0].ID, BuyerID: "bob", Fingerprint: "fp-bob"})
	if err != nil {
		t.Fatal(err)
	}
	got, _ := reg.GetByOrder("ord-1")
	if got.OwnerID != "bob" {
		t.Fatalf("owner=%s", got.OwnerID)
	}
	if reg.PendingCount() != 1 {
		t.Fatalf("pending=%d", reg.PendingCount())
	}

	sim := chain.NewSimulator(ideal.Chain)
	w := &settle.Worker{Policy: ideal.Chain, Reg: reg, Minter: chain.NewMinter(sim, ideal.Chain)}
	if n := w.RunOnce(ctx); n != 1 {
		t.Fatalf("settled=%d trade=%s token=%s", n, tr.ID, asset.TokenID)
	}
	if reg.PendingCount() != 0 {
		t.Fatalf("pending leftover=%d", reg.PendingCount())
	}
}

func TestSecondaryMarket_DoubleSpendBlocked(t *testing.T) {
	mr, _ := miniredis.Run()
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	lk, _ := lock.New(rdb)
	ideal := policy.Ideal()
	ideal.Risk.InstanceQPS = 1_000_000
	ideal.Risk.UserQPS = 1_000_000
	ideal.Risk.IPQPS = 1_000_000
	ideal.Risk.DeviceQPS = 1_000_000
	reg := mint.NewRegistry()
	dir := identity.NewDirectory()
	dir.Upsert(identity.Profile{UserID: "alice", WalletAddress: "0xa", KYCPassed: true})
	dir.Upsert(identity.Profile{UserID: "bob", WalletAddress: "0xb", KYCPassed: true})
	dir.Upsert(identity.Profile{UserID: "carol", WalletAddress: "0xc", KYCPassed: true})
	svc := market.NewService(ideal, reg, dir, gateway.NewGateFromPolicy(ideal.Risk), lk)
	ctx := context.Background()
	_, _ = reg.ConfirmMint(ctx, "o", "c", "alice", "0xa")
	_ = reg.AttachTxHash("o", "0x1")
	l, _ := svc.ListAsset("alice", "o", "1")
	_, err := svc.Buy(ctx, market.BuyRequest{ListingID: l.ID, BuyerID: "bob", Fingerprint: "b"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.Buy(ctx, market.BuyRequest{ListingID: l.ID, BuyerID: "carol", Fingerprint: "c"})
	if err == nil {
		t.Fatal("expected listing consumed")
	}
	got, _ := reg.GetByOrder("o")
	if got.OwnerID != "bob" {
		t.Fatalf("owner=%s", got.OwnerID)
	}
}

func TestCaptchaFailBansFingerprint(t *testing.T) {
	dir := identity.NewDirectory()
	ideal := policy.Ideal()
	g := gateway.NewGateFromPolicy(ideal.Risk)
	for i := 0; i < ideal.Risk.CaptchaFailBanHits; i++ {
		_, ban := dir.RecordCaptchaFail("bad-fp", ideal.Risk.CaptchaFailBanHits)
		if ban {
			g.Bloom.AddMalicious("bad-fp")
		}
	}
	ok, reason := g.Admit("bad-fp")
	if ok || reason != "BLOOM_BLOCK" {
		t.Fatalf("want BLOOM_BLOCK got ok=%v reason=%s", ok, reason)
	}
	_ = time.Second
}
