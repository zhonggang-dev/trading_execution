package postgres

import (
	"context"
	"testing"
	"time"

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
	if len(planned) != 1 || len(planned[0].RequiredAt) != 1 || !planned[0].RequiredAt[0].Equal(second) {
		t.Fatal("failed recheck was cooled down", planned)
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
