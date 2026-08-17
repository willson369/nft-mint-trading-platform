package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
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

func TestAPI_MintThenSecondaryTrade(t *testing.T) {
	mr, _ := miniredis.Run()
	defer mr.Close()
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	stock, err := inventory.NewStockService(rdb)
	if err != nil {
		t.Fatal(err)
	}
	lk, _ := lock.New(rdb)
	ideal := policy.Ideal()
	ideal.Risk.InstanceQPS = 1_000_000
	ideal.Risk.UserQPS = 1_000_000
	ideal.Risk.IPQPS = 1_000_000
	ideal.Risk.DeviceQPS = 1_000_000

	broker := mq.NewBroker(1024)
	reg := mint.NewRegistry()
	dir := identity.NewDirectory()
	cat := catalog.NewStore()
	sim := chain.NewSimulator(ideal.Chain)
	minter := chain.NewMinter(sim, ideal.Chain)
	gate := gateway.NewGateFromPolicy(ideal.Risk)
	orders := order.NewService(ideal, gate, stock, broker, dir, reg, minter)
	orders.Catalog = cat
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	orders.StartAsyncPersist(ctx, 4)

	api := &httpapi.API{
		Policy:    ideal,
		Catalog:   cat,
		Stock:     stock,
		Orders:    orders,
		Market:    market.NewService(ideal, reg, dir, gate, lk),
		Identity:  dir,
		Registry:  reg,
		Broker:    broker,
		Gate:      gate,
		Settle:    &settle.Worker{Policy: ideal.Chain, Reg: reg, Minter: minter},
		Reconcile: &reconcile.Checker{Policy: ideal.Ops, Stock: stock, Reg: reg, Broker: broker, Catalog: cat},
	}
	ts := httptest.NewServer(api.Handler())
	defer ts.Close()

	post := func(path string, body any) *http.Response {
		t.Helper()
		b, _ := json.Marshal(body)
		resp, err := http.Post(ts.URL+path, "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	resp := post("/admin/collections", catalog.Collection{
		ID: "drop", Name: "Drop", Supply: 5, PriceWei: "1", MaxPerUser: 1,
		SaleStart: time.Now().Add(-time.Minute), SaleEnd: time.Now().Add(time.Hour),
	})
	if resp.StatusCode != 200 {
		t.Fatalf("seed collection %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	resp = post("/admin/identity", identity.Profile{UserID: "alice", WalletAddress: "0xalice", KYCPassed: true})
	_ = resp.Body.Close()
	resp = post("/admin/identity", identity.Profile{UserID: "bob", WalletAddress: "0xbob", KYCPassed: true})
	_ = resp.Body.Close()

	resp = post("/v1/mint/place", order.PlaceRequest{
		CollectionID: "drop", UserID: "alice", RequestID: "ord-alice", Fingerprint: "fa",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("place %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if a, ok := reg.GetByOrder("ord-alice"); ok && a.TxHash != "" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	a, ok := reg.GetByOrder("ord-alice")
	if !ok || a.TxHash == "" {
		t.Fatal("mint not settled")
	}

	resp = post("/v1/market/list", map[string]string{
		"sellerId": "alice", "orderId": "ord-alice", "priceWei": "2",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("list %d", resp.StatusCode)
	}
	var listing market.Listing
	_ = json.NewDecoder(resp.Body).Decode(&listing)
	_ = resp.Body.Close()

	resp = post("/v1/market/buy", market.BuyRequest{ListingID: listing.ID, BuyerID: "bob", Fingerprint: "fb"})
	if resp.StatusCode != 200 {
		t.Fatalf("buy %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	resp = post("/admin/settle", map[string]string{})
	if resp.StatusCode != 200 {
		t.Fatalf("settle %d", resp.StatusCode)
	}
	_ = resp.Body.Close()

	got, _ := reg.GetByOrder("ord-alice")
	if got.OwnerID != "bob" {
		t.Fatalf("owner=%s", got.OwnerID)
	}
}
