package catalog_test

import (
	"testing"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/catalog"
)

func TestSaleWindow(t *testing.T) {
	s := catalog.NewStore()
	now := time.Now()
	_ = s.Upsert(catalog.Collection{
		ID: "d", Name: "Drop", Supply: 10, MaxPerUser: 1,
		SaleStart: now.Add(time.Hour), SaleEnd: now.Add(2 * time.Hour),
	})
	if st := s.SaleStatus("d", now); st != "SALE_NOT_STARTED" {
		t.Fatalf("%s", st)
	}
	if st := s.SaleStatus("d", now.Add(90*time.Minute)); st != "ON_SALE" {
		t.Fatalf("%s", st)
	}
	if st := s.SaleStatus("d", now.Add(3*time.Hour)); st != "SALE_ENDED" {
		t.Fatalf("%s", st)
	}
}
