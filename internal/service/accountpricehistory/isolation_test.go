package accountpricehistory

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/service/consolev2"
)

type incompleteTargetStore struct {
	*memoryStore
	problem error
}

func (s incompleteTargetStore) Targets(context.Context, time.Time) ([]Window, error) {
	return s.targets, s.problem
}

func TestHistoryIncompleteAccountsYieldPartialWorkAndFailure(t *testing.T) {
	at := time.Date(2026, 12, 16, 4, 12, 0, 0, time.UTC)
	second := at.Add(3 * time.Minute)
	now := at.Add(10 * time.Minute)
	facts := requirementFacts(now, map[string][]consolev2.CohortReplayLot{
		"one": {requirementLot("one", "first", "shared", "1", "1", at)},
		"two": {requirementLot("two", "second", "shared", "2", "2", second)},
	})
	bad := consolev2.CohortUnavailableAccount{ExecutionAccountID: "bad", MarketSource: "POLYMARKET", Reason: "missing_disposition_evidence"}
	facts.UnavailableAccounts = []consolev2.CohortUnavailableAccount{bad}
	targets, err := BuildRequirements(context.Background(), facts)
	var gap *IncompleteAccountsError
	if !errors.As(err, &gap) || gap.MissingDisposition != 1 || len(targets) != 1 || !reflect.DeepEqual(RequiredTimes(targets[0]), []time.Time{at, second}) {
		t.Fatal("shared market should be planned once for verified owners", targets, err)
	}
	for _, opt := range []SyncOptions{{Now: now, MaxWindows: 1}, {Now: now, DryRun: true}, {Now: now, AllWindows: true}} {
		store := incompleteTargetStore{&memoryStore{targets: targets}, gap}
		src := &seriesTestSource{}
		r, err := Run(context.Background(), store, src, opt)
		wantSaved := 1
		if opt.DryRun {
			wantSaved = 0
		}
		if !errors.Is(err, gap) || r.Targets != 1 || r.Saved != wantSaved || src.calls != wantSaved || len(store.saves) != wantSaved || r.Failed != 0 || len(r.Failures) != 1 || r.Failures[0].Reason != "incomplete_accounts" || r.FinishedAt.IsZero() {
			t.Fatal("incomplete run must report the gap separately from actual window counts", r, err)
		}
	}
	for _, problem := range []error{context.Canceled, errors.Join(gap, errors.New("database read failure"))} {
		store := incompleteTargetStore{&memoryStore{targets: targets}, problem}
		r, err := Run(context.Background(), store, nil, SyncOptions{Now: now})
		if !errors.Is(err, problem) || len(store.saves) != 0 || r.Planned != 0 {
			t.Fatal("shared dependency must prevent all work", r, err)
		}
	}
	// Exclusions must be complete, disjoint, explicit and known.
	unknown := bad
	unknown.Reason = "unexpected"
	overlap := bad
	overlap.ExecutionAccountID = "one"
	for _, problems := range [][]consolev2.CohortUnavailableAccount{{bad, bad}, {unknown}, {overlap}} {
		facts.UnavailableAccounts = problems
		if targets, e := BuildRequirements(context.Background(), facts); e == nil || errors.As(e, &gap) || len(targets) != 0 {
			t.Fatal("untrusted exclusion", targets, e)
		}
	}
}
