package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	h "github.com/UniPat-AI/trading_execution/internal/service/accountpricehistory"
)

func TestPostgresIntegrationHistoryIncompleteAccountKeepsHealthyRequirements(t *testing.T) {
	f := newKalshiNettingFixture(t, "healthy-history", "100")
	good := f.buy("SHARED", "YES", "2", "0.4", "0.01")
	f.account = "gap-history"
	seedKalshiSettlementAccount(t, f.database, f.account, "100")
	bad := f.buy("SHARED", "YES", "3", "0.4", "0.01")
	f.buy("ONLY-BAD", "YES", "4", "0.4", "0.01")
	if _, err := f.database.Exec(`UPDATE position_lots SET status='CLOSED', remaining_cost=0,remaining_shares=0,closed_at=$2 WHERE opening_fill_key=$1`, bad.Fill.Key, f.tick()); err != nil {
		t.Fatal(err)
	}
	now := f.clock.Add(time.Minute)
	store := NewAccountPriceHistoryWorkerStore(f.database)
	check := func(wantMissing, wantInvalid int) {
		t.Helper()
		targets, err := store.Targets(context.Background(), now)
		var gap *h.IncompleteAccountsError
		if !errors.As(err, &gap) || gap.MissingDisposition != wantMissing || gap.InvalidHolding != wantInvalid {
			t.Fatal("silent account exclusion or shared failure", err)
		}
		if len(targets) != 1 || targets[0].Asset.MarketID != "SHARED" || !containsRequired(targets[0], good.Fill.MatchedAt) || containsRequired(targets[0], bad.Fill.MatchedAt) {
			t.Fatal("bad owner leaked or asset was dropped for both owners", targets)
		}
	}
	check(1, 0)
	// The preliminary lifecycle scan must also isolate an attributable problem.
	if _, err := f.database.Exec(`UPDATE position_lots SET closed_at=opened_at-interval '1 second' WHERE opening_fill_key=$1`, bad.Fill.Key); err != nil {
		t.Fatal(err)
	}
	check(0, 1)
}
