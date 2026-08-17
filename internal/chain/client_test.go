package chain_test

import (
	"context"
	"errors"
	"testing"

	"github.com/willson369/nft-mint-trading-platform/internal/chain"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

func TestMinter_RetryThenSuccess(t *testing.T) {
	p := policy.Ideal().Chain
	sim := chain.NewSimulator(p)
	sim.InjectFailures(2)
	m := chain.NewMinter(sim, p)
	rcpt, err := m.MintWithRetry(context.Background(), chain.MintRequest{
		OrderID: "o1", CollectionID: "col", TokenID: "col-1", ToAddress: "0xabc",
	})
	if err != nil {
		t.Fatal(err)
	}
	if rcpt.Status != 1 || rcpt.TxHash == "" {
		t.Fatalf("bad receipt: %+v", rcpt)
	}
}

func TestMinter_Exhausted(t *testing.T) {
	p := policy.Ideal().Chain
	p.MintRetries = 2
	sim := chain.NewSimulator(p)
	sim.InjectFailures(10)
	m := chain.NewMinter(sim, p)
	_, err := m.MintWithRetry(context.Background(), chain.MintRequest{
		OrderID: "o2", CollectionID: "col", TokenID: "col-2", ToAddress: "0xabc",
	})
	if !errors.Is(err, chain.ErrMintExhausted) {
		t.Fatalf("want exhausted got %v", err)
	}
}

func TestMinter_IdempotentByOrderID(t *testing.T) {
	p := policy.Ideal().Chain
	sim := chain.NewSimulator(p)
	m := chain.NewMinter(sim, p)
	req := chain.MintRequest{OrderID: "same", CollectionID: "c", TokenID: "c-1", ToAddress: "0x1"}
	a, err := m.MintWithRetry(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := m.MintWithRetry(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	if a.TxHash != b.TxHash {
		t.Fatalf("idempotency broken")
	}
}
