package reconcile

import (
	"context"
	"log"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/catalog"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
)

// Checker compares Redis remaining stock vs minted assets for a known initial supply.
type Checker struct {
	Policy  policy.OpsPolicy
	Stock   *inventory.StockService
	Reg     *mint.Registry
	Broker  *mq.Broker
	Catalog *catalog.Store
	Log     *log.Logger
}

type CollectionSpec struct {
	ID            string
	InitialSupply int64
}

type Report struct {
	CollectionID   string
	RedisRemaining int64
	Minted         int64
	Accepted       int64
	ExpectedRemain int64
	Mismatch       bool
	Oversell       bool
	MQDepth        int
	MQLagAlert     bool
	Frozen         bool
}

func (c *Checker) Specs() []CollectionSpec {
	if c.Catalog == nil {
		return nil
	}
	cols := c.Catalog.All()
	out := make([]CollectionSpec, 0, len(cols))
	for _, col := range cols {
		out = append(out, CollectionSpec{ID: col.ID, InitialSupply: col.Supply})
	}
	return out
}

func (c *Checker) Check(ctx context.Context, spec CollectionSpec) (Report, error) {
	rem, err := c.Stock.Remaining(ctx, spec.ID)
	if err != nil {
		return Report{}, err
	}
	minted := int64(c.Reg.CountByCollection(spec.ID))
	accepted := spec.InitialSupply - rem
	if c.Catalog != nil {
		if col, ok := c.Catalog.Get(spec.ID); ok {
			accepted = col.Accepted
		}
	}
	rep := Report{
		CollectionID:   spec.ID,
		RedisRemaining: rem,
		Minted:         minted,
		Accepted:       accepted,
		ExpectedRemain: spec.InitialSupply - accepted,
		Mismatch:       rem+accepted != spec.InitialSupply,
		Oversell:       minted > spec.InitialSupply || rem+minted > spec.InitialSupply && c.Broker != nil && c.Broker.Stats().Depth+int(c.Broker.Stats().Inflight) == 0,
	}
	if c.Broker != nil {
		st := c.Broker.Stats()
		rep.MQDepth = st.Depth
		rep.MQLagAlert = st.Depth >= c.Policy.MQBacklogDepthAlert
		if st.OldestAge >= c.Policy.MQLagAlert && st.Depth > 0 {
			rep.MQLagAlert = true
		}
	}
	if (rep.Mismatch || rep.Oversell) && c.Policy.FreezeOnReconcileMiss {
		c.Reg.Freeze(spec.ID)
		rep.Frozen = true
		if c.Log != nil {
			c.Log.Printf("P0 reconcile freeze collection=%s redis=%d accepted=%d minted=%d supply=%d mismatch=%v oversell=%v",
				spec.ID, rem, accepted, minted, spec.InitialSupply, rep.Mismatch, rep.Oversell)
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
		use := specs
		if len(use) == 0 {
			use = c.Specs()
		}
		for _, sp := range use {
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
