package mint

import (
	"context"
	"fmt"
	"sync"
)

// Asset represents a uniquely owned digital collectible after mint/confirmation.
type Asset struct {
	TokenID      string
	CollectionID string
	OwnerID      string
	TxHash       string // chain confirmation; empty until on-chain settle
}

// Registry is the off-chain ownership ledger with uniqueness guarantees.
type Registry struct {
	mu     sync.RWMutex
	byID   map[string]Asset
	nextID int64
}

func NewRegistry() *Registry {
	return &Registry{byID: make(map[string]Asset)}
}

// ConfirmMint allocates a unique token id for an accepted order (idempotent by orderID).
func (r *Registry) ConfirmMint(_ context.Context, orderID, collectionID, ownerID string) (Asset, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if a, ok := r.byID[orderID]; ok {
		return a, nil
	}
	r.nextID++
	a := Asset{
		TokenID:      fmt.Sprintf("%s-%d", collectionID, r.nextID),
		CollectionID: collectionID,
		OwnerID:      ownerID,
	}
	r.byID[orderID] = a
	return a, nil
}

func (r *Registry) GetByOrder(orderID string) (Asset, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.byID[orderID]
	return a, ok
}

func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byID)
}

// Transfer moves secondary-market ownership (off-chain book; chain settle is external).
func (r *Registry) Transfer(orderID, from, to string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.byID[orderID]
	if !ok {
		return fmt.Errorf("asset not found")
	}
	if a.OwnerID != from {
		return fmt.Errorf("owner mismatch")
	}
	a.OwnerID = to
	r.byID[orderID] = a
	return nil
}
