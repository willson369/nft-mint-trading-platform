package mint

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Asset represents a uniquely owned digital collectible after mint/confirmation.
type Asset struct {
	OrderID      string    `json:"orderId"`
	TokenID      string    `json:"tokenId"`
	CollectionID string    `json:"collectionId"`
	OwnerID      string    `json:"ownerId"`
	Wallet       string    `json:"wallet"`
	TxHash       string    `json:"txHash"`
	SettledAt    time.Time `json:"settledAt,omitempty"`
}

// PendingTransfer is a secondary-market trade awaiting batch on-chain settle.
type PendingTransfer struct {
	TradeID    string
	OrderID    string
	TokenID    string
	From       string
	To         string
	FromWallet string
	ToWallet   string
	CreatedAt  time.Time
}

// Registry is the off-chain ownership ledger with uniqueness guarantees.
type Registry struct {
	mu      sync.RWMutex
	byID    map[string]Asset // orderID -> asset
	byToken map[string]string
	nextID  int64
	pending []PendingTransfer
	frozen  map[string]bool // collection freeze on reconcile miss
}

func NewRegistry() *Registry {
	return &Registry{
		byID:    make(map[string]Asset),
		byToken: make(map[string]string),
		frozen:  make(map[string]bool),
	}
}

func (r *Registry) Freeze(collectionID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.frozen[collectionID] = true
}

func (r *Registry) IsFrozen(collectionID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.frozen[collectionID]
}

// ConfirmMint allocates a unique token id for an accepted order (idempotent by orderID).
func (r *Registry) ConfirmMint(_ context.Context, orderID, collectionID, ownerID, wallet string) (Asset, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen[collectionID] {
		return Asset{}, fmt.Errorf("collection frozen")
	}
	if a, ok := r.byID[orderID]; ok {
		return a, nil
	}
	r.nextID++
	a := Asset{
		OrderID:      orderID,
		TokenID:      fmt.Sprintf("%s-%d", collectionID, r.nextID),
		CollectionID: collectionID,
		OwnerID:      ownerID,
		Wallet:       wallet,
	}
	r.byID[orderID] = a
	r.byToken[a.TokenID] = orderID
	return a, nil
}

// AttachTxHash records ideal ownership proof from chain receipt.
func (r *Registry) AttachTxHash(orderID, txHash string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.byID[orderID]
	if !ok {
		return fmt.Errorf("asset not found")
	}
	a.TxHash = txHash
	a.SettledAt = time.Now().UTC()
	r.byID[orderID] = a
	return nil
}

func (r *Registry) GetByOrder(orderID string) (Asset, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.byID[orderID]
	return a, ok
}

func (r *Registry) GetByToken(tokenID string) (Asset, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	oid, ok := r.byToken[tokenID]
	if !ok {
		return Asset{}, false
	}
	a, ok := r.byID[oid]
	return a, ok
}

func (r *Registry) ListByOwner(ownerID string) []Asset {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Asset, 0)
	for _, a := range r.byID {
		if a.OwnerID == ownerID {
			out = append(out, a)
		}
	}
	return out
}

func (r *Registry) Count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byID)
}

func (r *Registry) CountByCollection(collectionID string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	n := 0
	for _, a := range r.byID {
		if a.CollectionID == collectionID {
			n++
		}
	}
	return n
}

// Transfer moves secondary-market ownership off-chain and queues batch settle.
func (r *Registry) Transfer(orderID, from, to, toWallet, tradeID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	a, ok := r.byID[orderID]
	if !ok {
		return fmt.Errorf("asset not found")
	}
	if a.OwnerID != from {
		return fmt.Errorf("owner mismatch")
	}
	if to == from {
		return fmt.Errorf("self transfer")
	}
	fromWallet := a.Wallet
	a.OwnerID = to
	if toWallet != "" {
		a.Wallet = toWallet
	}
	r.byID[orderID] = a
	if tradeID == "" {
		tradeID = fmt.Sprintf("%s-%d", orderID, time.Now().UnixNano())
	}
	r.pending = append(r.pending, PendingTransfer{
		TradeID:    tradeID,
		OrderID:    orderID,
		TokenID:    a.TokenID,
		From:       from,
		To:         to,
		FromWallet: fromWallet,
		ToWallet:   a.Wallet,
		CreatedAt:  time.Now().UTC(),
	})
	return nil
}

// DrainPending returns up to max pending transfers for batch on-chain settle.
func (r *Registry) DrainPending(max int) []PendingTransfer {
	r.mu.Lock()
	defer r.mu.Unlock()
	if max <= 0 || len(r.pending) == 0 {
		return nil
	}
	if max > len(r.pending) {
		max = len(r.pending)
	}
	out := append([]PendingTransfer(nil), r.pending[:max]...)
	r.pending = r.pending[max:]
	return out
}

func (r *Registry) PendingCount() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.pending)
}

func (r *Registry) Requeue(items []PendingTransfer) {
	if len(items) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.pending = append(items, r.pending...)
}
