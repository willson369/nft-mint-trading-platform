package reconcile

import (
	"context"
	"log"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

// Checker compares Redis remaining stock vs minted assets for a known initial supply.
type Checker struct {
	Policy policy.OpsPolicy
	Stock  *inventory.StockService
	Reg    *mint.Registry
	Broker *mq.Broker
	Log    *log.Logger
}

type CollectionSpec struct {
	ID            string
	InitialSupply int64
}

type Report struct {
	CollectionID   string
	RedisRemaining int64
	Minted         int64
	ExpectedRemain int64
	Mismatch       bool
	MQDepth        int
	MQLagAlert     bool
}

func (c *Checker) Check(ctx context.Context, spec CollectionSpec) (Report, error) {
	rem, err := c.Stock.Remaining(ctx, spec.ID)
	if err != nil {
		return Report{}, err
	}
	minted := int64(c.Reg.CountByCollection(spec.ID))
	expected := spec.InitialSupply - minted
	rep := Report{
		CollectionID:   spec.ID,
		RedisRemaining: rem,
		Minted:         minted,
		ExpectedRemain: expected,
		Mismatch:       rem != expected,
	}
	if c.Broker != nil {
		st := c.Broker.Stats()
		rep.MQDepth = st.Depth
		rep.MQLagAlert = st.Depth >= c.Policy.MQBacklogDepthAlert
	}
	if rep.Mismatch && c.Policy.FreezeOnReconcileMiss {
		c.Reg.Freeze(spec.ID)
		if c.Log != nil {
			c.Log.Printf("P0 reconcile mismatch collection=%s redis=%d expected=%d minted=%d — FROZEN",
				spec.ID, rem, expected, minted)
		}
	}
	return rep, nil
}

func (c *Checker) Loop(ctx context.Context, specs []CollectionSpec) {
	interval := c.Policy.ReconcileInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		for _, sp := range specs {
			if _, err := c.Check(ctx, sp); err != nil && c.Log != nil {
				c.Log.Printf("reconcile error: %v", err)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
