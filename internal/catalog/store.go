package catalog

import (
	"fmt"
	"sync"
	"time"
)

// Collection is a primary-market drop with unique supply.
type Collection struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Supply      int64     `json:"supply"`
	PriceWei    string    `json:"priceWei"`
	MaxPerUser  int64     `json:"maxPerUser"`
	SaleStart   time.Time `json:"saleStart"`
	SaleEnd     time.Time `json:"saleEnd"`
	Accepted    int64     `json:"accepted"`
	Description string    `json:"description,omitempty"`
}

// Store is the off-chain collection catalog (source of reconcile supply).
type Store struct {
	mu   sync.RWMutex
	byID map[string]*Collection
}

func NewStore() *Store {
	return &Store{byID: make(map[string]*Collection)}
}

func (s *Store) Upsert(c Collection) error {
	if c.ID == "" || c.Supply < 1 {
		return fmt.Errorf("invalid collection")
	}
	if c.MaxPerUser < 1 {
		c.MaxPerUser = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, ok := s.byID[c.ID]; ok {
		c.Accepted = prev.Accepted
	}
	cp := c
	s.byID[c.ID] = &cp
	return nil
}

func (s *Store) Get(id string) (Collection, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	c, ok := s.byID[id]
	if !ok {
		return Collection{}, false
	}
	return *c, true
}

func (s *Store) All() []Collection {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Collection, 0, len(s.byID))
	for _, c := range s.byID {
		out = append(out, *c)
	}
	return out
}

func (s *Store) AddAccepted(id string, delta int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.byID[id]; ok {
		c.Accepted += delta
		if c.Accepted < 0 {
			c.Accepted = 0
		}
	}
}

func (s *Store) SaleStatus(id string, now time.Time) string {
	c, ok := s.Get(id)
	if !ok {
		return "NOT_FOUND"
	}
	if !c.SaleStart.IsZero() && now.Before(c.SaleStart) {
		return "SALE_NOT_STARTED"
	}
	if !c.SaleEnd.IsZero() && now.After(c.SaleEnd) {
		return "SALE_ENDED"
	}
	return "ON_SALE"
}
