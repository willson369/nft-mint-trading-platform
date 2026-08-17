package settle

import (
	"context"
	"log"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/chain"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

// Worker periodically batch-settles secondary-market transfers on-chain.
type Worker struct {
	Policy policy.ChainPolicy
	Reg    *mint.Registry
	Minter *chain.Minter
	Log    *log.Logger
	Settled int
}

func (w *Worker) RunOnce(ctx context.Context) int {
	max := w.Policy.BatchSettleMaxTrades
	if max < 1 {
		max = 500
	}
	batch := w.Reg.DrainPending(max)
	if len(batch) == 0 {
		return 0
	}
	var failed []mint.PendingTransfer
	n := 0
	for _, p := range batch {
		if w.Minter == nil {
			n++
			continue
		}
		_, err := w.Minter.TransferWithRetry(ctx, chain.TransferRequest{
			TradeID:   p.TradeID,
			TokenID:   p.TokenID,
			From:      p.FromWallet,
			ToAddress: p.ToWallet,
		})
		if err != nil {
			failed = append(failed, p)
			if w.Log != nil {
				w.Log.Printf("batch settle failed trade=%s token=%s: %v", p.TradeID, p.TokenID, err)
			}
			continue
		}
		n++
	}
	w.Reg.Requeue(failed)
	w.Settled += n
	return n
}

func (w *Worker) Loop(ctx context.Context) {
	every := w.Policy.BatchSettleEvery
	if every <= 0 {
		every = 5 * time.Minute
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if w.Reg.PendingCount() >= w.Policy.BatchSettleMaxTrades {
			w.RunOnce(ctx)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.RunOnce(ctx)
		}
	}
}
