package httpapi

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/willson369/nft-mint-trading-platform/internal/catalog"
	"github.com/willson369/nft-mint-trading-platform/internal/gateway"
	"github.com/willson369/nft-mint-trading-platform/internal/identity"
	"github.com/willson369/nft-mint-trading-platform/internal/inventory"
	"github.com/willson369/nft-mint-trading-platform/internal/market"
	"github.com/willson369/nft-mint-trading-platform/internal/mint"
	"github.com/willson369/nft-mint-trading-platform/internal/mq"
	"github.com/willson369/nft-mint-trading-platform/internal/order"
	"github.com/willson369/nft-mint-trading-platform/internal/policy"
	"github.com/willson369/nft-mint-trading-platform/internal/reconcile"
	"github.com/willson369/nft-mint-trading-platform/internal/settle"
)

// API is the public HTTP surface for mint + secondary market.
type API struct {
	Policy    policy.IdealDefaults
	Catalog   *catalog.Store
	Stock     *inventory.StockService
	Orders    *order.Service
	Market    *market.Service
	Identity  *identity.Directory
	Registry  *mint.Registry
	Broker    *mq.Broker
	Gate      *gateway.Gate
	Settle    *settle.Worker
	Reconcile *reconcile.Checker
}

func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", a.health)
	mux.HandleFunc("/readyz", a.health)
	mux.HandleFunc("/v1/policy", a.policy)
	mux.HandleFunc("/v1/stats", a.stats)
	mux.HandleFunc("/v1/collections", a.collections)
	mux.HandleFunc("/v1/mint/place", a.place)
	mux.HandleFunc("/v1/assets/", a.assets)
	mux.HandleFunc("/v1/users/", a.users)
	mux.HandleFunc("/v1/market/listings", a.listings)
	mux.HandleFunc("/v1/market/list", a.listAsset)
	mux.HandleFunc("/v1/market/buy", a.buy)
	mux.HandleFunc("/v1/market/cancel", a.cancelListing)
	mux.HandleFunc("/v1/market/trades", a.trades)
	mux.HandleFunc("/v1/risk/captcha-fail", a.captchaFail)
	mux.HandleFunc("/v1/risk/blacklist", a.blacklist)
	mux.HandleFunc("/admin/collections", a.adminCollection)
	mux.HandleFunc("/admin/identity", a.adminIdentity)
	mux.HandleFunc("/admin/settle", a.adminSettle)
	mux.HandleFunc("/admin/reconcile", a.adminReconcile)
	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (a *API) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

func (a *API) policy(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, a.Policy)
}

func (a *API) stats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, map[string]any{
		"mq":         a.Broker.Stats(),
		"minted":     a.Registry.Count(),
		"pendingXfer": a.Registry.PendingCount(),
		"listings":   len(a.Market.OpenListings()),
		"settled":    a.Settle.Settled,
	})
}

func (a *API) collections(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method", 405)
		return
	}
	writeJSON(w, 200, a.Catalog.All())
}

func (a *API) place(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method", 405)
		return
	}
	var req order.PlaceRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if req.IP == "" {
		req.IP = r.RemoteAddr
	}
	res, err := a.Orders.Place(r.Context(), req)
	if err != nil && (res == nil || res.Reason != "MQ_FULL") {
		http.Error(w, err.Error(), 500)
		return
	}
	status := 200
	if res != nil && !res.Accepted {
		status = 409
	}
	writeJSON(w, status, res)
}

func (a *API) assets(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/v1/assets/")
	if id == "" {
		http.NotFound(w, r)
		return
	}
	if asset, ok := a.Registry.GetByOrder(id); ok {
		writeJSON(w, 200, asset)
		return
	}
	if asset, ok := a.Registry.GetByToken(id); ok {
		writeJSON(w, 200, asset)
		return
	}
	http.NotFound(w, r)
}

func (a *API) users(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/v1/users/")
	parts := strings.Split(rest, "/")
	if len(parts) < 2 || parts[1] != "assets" {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, 200, a.Registry.ListByOwner(parts[0]))
}

func (a *API) listings(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, a.Market.OpenListings())
}

func (a *API) listAsset(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SellerID string `json:"sellerId"`
		OrderID  string `json:"orderId"`
		PriceWei string `json:"priceWei"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	l, err := a.Market.ListAsset(body.SellerID, body.OrderID, body.PriceWei)
	if err != nil {
		writeJSON(w, 409, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, l)
}

func (a *API) buy(w http.ResponseWriter, r *http.Request) {
	var req market.BuyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if req.IP == "" {
		req.IP = r.RemoteAddr
	}
	tr, err := a.Market.Buy(r.Context(), req)
	if err != nil {
		writeJSON(w, 409, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, tr)
}

func (a *API) cancelListing(w http.ResponseWriter, r *http.Request) {
	var body struct {
		SellerID  string `json:"sellerId"`
		ListingID string `json:"listingId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := a.Market.Cancel(body.SellerID, body.ListingID); err != nil {
		writeJSON(w, 409, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, map[string]bool{"ok": true})
}

func (a *API) trades(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, 200, a.Market.Trades())
}

func (a *API) captchaFail(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Fingerprint string `json:"fingerprint"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	n, ban := a.Identity.RecordCaptchaFail(body.Fingerprint, a.Policy.Risk.CaptchaFailBanHits)
	if ban {
		a.Gate.Bloom.AddMalicious(body.Fingerprint)
	}
	writeJSON(w, 200, map[string]any{"fails": n, "banned": ban})
}

func (a *API) blacklist(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Fingerprint string `json:"fingerprint"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	a.Gate.Bloom.AddMalicious(body.Fingerprint)
	writeJSON(w, 200, map[string]bool{"ok": true})
}

func (a *API) adminCollection(w http.ResponseWriter, r *http.Request) {
	var c catalog.Collection
	if err := json.NewDecoder(r.Body).Decode(&c); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if c.SaleStart.IsZero() {
		c.SaleStart = time.Now().Add(-time.Minute)
	}
	if c.SaleEnd.IsZero() {
		c.SaleEnd = time.Now().Add(24 * time.Hour)
	}
	if err := a.Catalog.Upsert(c); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	if err := a.Stock.SeedStock(r.Context(), c.ID, c.Supply); err != nil {
		http.Error(w, err.Error(), 500)
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true, "collection": c})
}

func (a *API) adminIdentity(w http.ResponseWriter, r *http.Request) {
	var p identity.Profile
	if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	a.Identity.Upsert(p)
	writeJSON(w, 200, map[string]bool{"ok": true})
}

func (a *API) adminSettle(w http.ResponseWriter, r *http.Request) {
	n := a.Settle.RunOnce(r.Context())
	writeJSON(w, 200, map[string]any{"settled": n, "pending": a.Registry.PendingCount()})
}

func (a *API) adminReconcile(w http.ResponseWriter, r *http.Request) {
	var reports []reconcile.Report
	for _, sp := range a.Reconcile.Specs() {
		rep, err := a.Reconcile.Check(r.Context(), sp)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		reports = append(reports, rep)
	}
	writeJSON(w, 200, reports)
}
