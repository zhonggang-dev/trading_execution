package postgres

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/adapter/accountprices"
	h "github.com/UniPat-AI/trading_execution/internal/service/accountpricehistory"
)

func TestPostgresIntegrationHistoryStaleKeepsExactSamplesAndReopensErrors(t *testing.T) {
	db := historyStoreDatabase(t)
	ctx := context.Background()
	store := NewAccountPriceHistoryWorkerStore(db)
	a := historyTestAsset()
	hour := time.Date(2026, 11, 16, 5, 0, 0, 0, time.UTC)
	second, third := hour.Add(time.Hour), hour.Add(2*time.Hour)
	fetched := third.Add(5 * time.Minute)
	window := func(ats ...time.Time) h.Window {
		return h.Window{Asset: a, From: ats[0], To: ats[len(ats)-1], RequiredAt: ats}
	}
	mark := func(at time.Time, state, reason string) h.Coverage {
		return h.Coverage{From: at, To: at, State: state, Reason: reason, FetchedAt: fetched}
	}
	save := func(w h.Window, coverage ...h.Coverage) {
		t.Helper()
		if err := store.Save(ctx, h.Result{Window: w, Series: h.Series{Coverage: coverage}}); err != nil {
			t.Fatal(err)
		}
		fetched = fetched.Add(time.Second)
	}
	check := func(count int, times ...time.Time) {
		t.Helper()
		w := window(hour, second, third)
		data, err := store.Load(ctx, []h.Window{w})
		if err != nil {
			t.Fatal(err)
		}
		series := data.Series[a.Key()]
		if len(series.Coverage) != count {
			t.Fatalf("unexpected active projections: %+v", series.Coverage)
		}
		seen := map[int64]bool{}
		for _, c := range series.Coverage {
			if c.IsStalePrice() {
				seen[c.From.UnixNano()] = true
			}
		}
		for _, at := range times {
			if !seen[at.UnixNano()] {
				t.Fatalf("lost marker at %v: %+v", at, series.Coverage)
			}
			delete(seen, at.UnixNano())
			if _, ok := h.PriceAt(series, at); ok {
				t.Fatal("stale marker gave a price")
			}
		}
		if len(seen) != 0 {
			t.Fatal("unrelated stale projection", seen)
		}
	}
	save(window(hour), mark(hour, "missing", "missing_prices"))
	for range 2 {
		save(window(hour, second, third), mark(hour, "missing", h.StalePMAsOf), mark(second, "missing", h.StalePMAsOf), mark(third, "missing", h.StalePMAsOf))
		check(3, hour, second, third)
	}
	// A sparse pair contains no evidence about the hour between it.
	save(window(hour, third), mark(hour, "missing", h.StalePMAsOf), mark(third, "missing", h.StalePMAsOf))
	check(3, hour, second, third)
	save(window(second), mark(second, "error", "source_unavailable"))
	check(3, hour, third)
	target := window(hour, second, third)
	data, err := store.Load(ctx, []h.Window{target})
	if err != nil {
		t.Fatal(err)
	}
	planned := h.Plan([]h.Window{target}, data, fetched.Add(time.Hour))
	if len(planned) != 1 || len(planned[0].RequiredAt) != 3 || !planned[0].RequiredAt[1].Equal(second) {
		t.Fatal("expected immediate recheck of both legacy and ordinary gaps", planned)
	}
	save(window(hour), mark(hour, "missing", "missing_prices"))
	check(3, third)
	save(window(hour), mark(hour, "missing", h.StalePMAsOf))
	save(window(hour), mark(hour, "complete", "hourly_refresh"))
	check(3, third)
	if err = store.Save(ctx, h.Result{Window: window(third), Series: h.Series{Settlements: []h.Settlement{{EffectiveAt: third, FetchedAt: fetched, Source: "OFFICIAL_SETTLEMENT", SourceReference: "proof", Price: "0"}}}}); err != nil {
		t.Fatal(err)
	}
	check(2)
	var audit int
	if err = db.QueryRow("SELECT count(*) FROM account_price_history_windows WHERE series::text LIKE '%pm_stale_as_of%'").Scan(&audit); err != nil || audit != 3 {
		t.Fatal("lost or duplicated audit evidence", audit, err)
	}
	for _, bad := range []h.Coverage{
		mark(second, "missing", h.StalePMAsOf), mark(hour, "complete", h.StalePMAsOf),
	} {
		if err = store.Save(ctx, h.Result{Window: window(hour), Series: h.Series{Coverage: []h.Coverage{bad}}}); err == nil {
			t.Fatal("accepted invalid coverage", bad)
		}
	}
	check(2)
}

// Reproduce the 7003353 No snapshot at 10:00 Shanghai time on Dec 21.
// The prior worker had already persisted the point but rejected it at 29h26m50s.
func TestPostgresIntegrationHistoryPMRechecksOldAsOfAndRetainsSourceTime(t *testing.T) {
	ctx := context.Background()
	db := historyStoreDatabase(t)
	worker := NewAccountPriceHistoryWorkerStore(db)
	asset := historyTestAsset()
	index, name := 1, "No"
	asset.MarketID, asset.OutcomeIndex, asset.OutcomeName = "7003353", &index, &name
	at := time.Unix(1797818400, 0).UTC()
	old := time.Unix(1797712390, 0).UTC()
	now := at.Add(65 * time.Minute)
	w := h.Window{Asset: asset, From: at, To: at, RequiredAt: []time.Time{at}}
	prior := h.Series{
		Points:   []h.Point{{At: old, SourceAt: &old, Price: "0.89", Source: "PM_HISTORY", FetchedAt: at}},
		Coverage: []h.Coverage{{From: at, To: at, State: "missing", Reason: h.StalePMAsOf, FetchedAt: at}},
	}
	if err := worker.Save(ctx, h.Result{Window: w, Series: prior}); err != nil {
		t.Fatal(err)
	}
	windows := []h.Window{w}
	data, err := worker.Load(ctx, windows)
	if err != nil {
		t.Fatal(err)
	}
	jobs := h.Plan(windows, data, now)
	if len(jobs) != 1 || jobs[0].RefreshAt != nil {
		t.Fatal("old mark blocked repair", jobs)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/prices-history":
			if r.URL.Query().Get("as_of") != "1797818400" || r.URL.Query().Get("token_id") != asset.TokenID {
				t.Error(r.URL)
			}
			fmt.Fprint(w, `{"data":[{"timestamp":1797712390,"price":0.89,"resolution_seconds":0}],"pagination":{"has_more":false}}`)
		case "/v2/resolutions":
			fmt.Fprint(w, `{"data":[{"condition_id":"condition","status":"posed"}]}`)
		default:
			t.Error(r.URL)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	src, err := accountprices.New(accountprices.Params{PMBaseURL: server.URL, RequestInterval: time.Nanosecond, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	result, err := src.FetchWithSeries(ctx, jobs[0], data.Series[asset.Key()])
	if err != nil {
		t.Fatal(err)
	}
	if err = worker.Save(ctx, result); err != nil {
		t.Fatal(err)
	}
	data, err = NewAccountPriceHistoryStore(db).Load(ctx, windows)
	if err != nil {
		t.Fatal(err)
	}
	series := data.Series[asset.Key()]
	point, ok := h.PriceAt(series, at)
	if !ok || point.Price != "0.89" || !point.At.Equal(old) || point.SourceAt == nil || !point.SourceAt.Equal(old) || point.ValidUntil == nil || !point.ValidUntil.Equal(at) {
		t.Fatal("lost verified price or original timestamp", point)
	}
	if _, ok = h.PriceAt(series, at.Add(time.Second)); ok {
		t.Fatal("extended beyond requested time")
	}
	if len(series.Coverage) != 1 || series.Coverage[0].State != "complete" || len(h.Plan(windows, data, now)) != 0 {
		t.Fatal("gap still pending", series.Coverage)
	}
}
