package accountcoremetrics

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/service/accountpricehistory"
	"github.com/UniPat-AI/trading_execution/internal/service/consolev2"
)

type CohortFactsReader interface {
	CohortMetricFacts(context.Context, consolev2.CohortFilter) (consolev2.CohortMetricFacts, error)
}

type CohortMetrics struct {
	Metrics
	OpenedAssetCount    int               `json:"opened_asset_count"`
	HoldingAssetCount   int               `json:"holding_asset_count"`
	ClosedAssetCount    int               `json:"closed_asset_count"`
	ROI                 *string           `json:"roi"`
	BuyFees             string            `json:"buy_fees"`
	SellFees            string            `json:"sell_fees"`
	MaxDrawdown         *string           `json:"max_drawdown"`
	DrawdownState       string            `json:"drawdown_state"`
	DrawdownCoverage    *DrawdownCoverage `json:"drawdown_coverage,omitempty"`
	SharpAnnual         *string           `json:"sharp_annual"`
	SharpAnnualCoverage *SharpeCoverage   `json:"sharp_annual_coverage"`
}

type CohortResponse struct {
	ObservedAt          time.Time                            `json:"observed_at"`
	AsOf                time.Time                            `json:"as_of"`
	OpeningFrom         *time.Time                           `json:"opening_from"`
	OpeningTo           *time.Time                           `json:"opening_to"`
	Items               []CohortMetrics                      `json:"items"`
	UnavailableAccounts []consolev2.CohortUnavailableAccount `json:"unavailable_accounts"`
}

func (s *Service) QueryCohort(ctx context.Context, filter consolev2.CohortFilter) (CohortResponse, error) {
	if s == nil {
		return CohortResponse{}, consolev2.ErrUnavailable
	}
	if err := consolev2.ValidateCohortFilter(filter); err != nil {
		return CohortResponse{}, err
	}
	reader, ok := s.facts.(CohortFactsReader)
	if !ok {
		return CohortResponse{}, consolev2.ErrUnavailable
	}
	factsCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	facts, err := reader.CohortMetricFacts(factsCtx, filter)
	cancel()
	if err != nil {
		return CohortResponse{}, err
	}
	replays := map[string]drawdownReplay{}
	asOf := facts.AsOf
	if asOf.IsZero() {
		asOf = facts.ObservedAt
	}
	historical := asOf.Before(facts.ObservedAt)
	if s.history != nil {
		for account, replay := range facts.Replay {
			r, e := prepareDrawdown(ctx, replay.Lots, account, asOf)
			if e != nil {
				return CohortResponse{}, e
			}
			replays[account] = r
		}
	}
	// Leave time within the HTTP deadline for replay and serialization even if
	// several account reads stall. Each individual read retains its 2s limit.
	historyBudget := 2 * time.Second
	if len(replays) > 1 {
		historyBudget = 3500 * time.Millisecond
	}
	historyCtx, cancelHistory := context.WithTimeout(ctx, historyBudget)
	defer cancelHistory()
	histories := s.startCohortHistory(historyCtx, replays)
	var priced Response
	if historical {
		// A past snapshot is valued only from this account's history at asOf.
		priced, err = s.assemble(facts.CoreMetricFacts, func(a consolev2.CoreAssetFact, _ string) Quote {
			loaded := histories[a.ExecutionAccountID].wait(historyCtx)
			return historicalQuote(a, loaded.data, s.history != nil && loaded.err == nil, asOf)
		})
	} else {
		priced, err = s.queryFacts(ctx, facts.CoreMetricFacts)
	}
	if err != nil {
		return CohortResponse{}, err
	}
	if ctx.Err() != nil {
		return CohortResponse{}, ctx.Err()
	}
	result := CohortResponse{ObservedAt: priced.ObservedAt, AsOf: asOf, OpeningFrom: facts.OpeningFrom, OpeningTo: facts.OpeningTo, Items: make([]CohortMetrics, 0, len(priced.Items)), UnavailableAccounts: append([]consolev2.CohortUnavailableAccount{}, facts.UnavailableAccounts...)}
	seen := map[string]bool{}
	for _, a := range facts.UnavailableAccounts {
		if a.Reason != "missing_disposition_evidence" || (a.MarketSource != "POLYMARKET" && a.MarketSource != "KALSHI") || a.ExecutionAccountID == "" || seen[a.ExecutionAccountID] || consolev2.ValidatePerformanceAccountID(a.ExecutionAccountID) != nil || (filter.ExecutionAccountID != "" && a.ExecutionAccountID != filter.ExecutionAccountID) {
			return CohortResponse{}, consolev2.ErrUnavailable
		}
		seen[a.ExecutionAccountID] = true
	}
	for _, m := range priced.Items {
		if seen[m.ExecutionAccountID] {
			return CohortResponse{}, consolev2.ErrUnavailable
		}
		seen[m.ExecutionAccountID] = true
		c, ok := facts.Cohorts[m.ExecutionAccountID]
		if !ok || c.HoldingAssetCount != m.AssetCount || c.OpenedAssetCount != c.HoldingAssetCount+c.ClosedAssetCount {
			return CohortResponse{}, consolev2.ErrUnavailable
		}
		for _, v := range []string{c.BuyFees, c.SellFees} {
			n, e := number(v)
			if e != nil || n.Sign() < 0 {
				return CohortResponse{}, consolev2.ErrUnavailable
			}
		}
		item := CohortMetrics{Metrics: m, OpenedAssetCount: c.OpenedAssetCount, HoldingAssetCount: c.HoldingAssetCount, ClosedAssetCount: c.ClosedAssetCount, BuyFees: c.BuyFees, SellFees: c.SellFees, MaxDrawdown: c.MaxDrawdown, DrawdownState: c.DrawdownState}
		loaded := histories[m.ExecutionAccountID].wait(historyCtx)
		delete(histories, m.ExecutionAccountID)
		s.finishDrawdown(ctx, &item, replays[m.ExecutionAccountID], loaded.data, loaded.err, asOf)
		s.finishSharpe(ctx, &item, replays[m.ExecutionAccountID], loaded.data, loaded.err, asOf)
		s.retainCompleteMetrics(&item, filter, asOf)
		s.recoverCompleteHistory(ctx, &item, replays[m.ExecutionAccountID], loaded.data, loaded.err, asOf)
		s.retainCompleteMetrics(&item, filter, asOf)
		if m.TotalPnL != nil {
			invested, e := number(m.CumulativeInvestedCost)
			if e != nil || invested.Sign() < 0 {
				return CohortResponse{}, consolev2.ErrUnavailable
			}
			if invested.Sign() > 0 {
				total, e := number(*m.TotalPnL)
				if e != nil {
					return CohortResponse{}, consolev2.ErrUnavailable
				}
				r := total.Quo(total, invested).FloatString(24)
				item.ROI = &r
			}
		}
		result.Items = append(result.Items, item)
	}
	if ctx.Err() != nil {
		return CohortResponse{}, ctx.Err()
	}
	raw, e := json.Marshal(result)
	if e != nil || len(raw) > 8*1024*1024 {
		return CohortResponse{}, consolev2.ErrUnavailable
	}
	return result, nil
}

type cohortHistoryResult struct {
	data accountpricehistory.Dataset
	err  error
}

type cohortHistoryRead struct {
	done   chan struct{}
	result cohortHistoryResult
}

func (r *cohortHistoryRead) wait(ctx context.Context) cohortHistoryResult {
	if r == nil {
		return cohortHistoryResult{}
	}
	select {
	case <-r.done:
		return r.result
	case <-ctx.Done():
		// Quotes may have taken longer than history. Keep a read that already
		// finished even when the shared deadline has also expired.
		select {
		case <-r.done:
			return r.result
		default:
			return cohortHistoryResult{err: ctx.Err()}
		}
	}
}

// Each account gets the same history windows, cache version and read budget
// as a single-account query. Quotes still run concurrently for the whole snapshot.
func (s *Service) startCohortHistory(ctx context.Context, replays map[string]drawdownReplay) map[string]*cohortHistoryRead {
	type job struct {
		windows []accountpricehistory.Window
		read    *cohortHistoryRead
	}
	var jobs []job
	pending := make(map[string]*cohortHistoryRead, len(replays))
	for account, replay := range replays {
		windows := mergeDrawdownWindows(replay.windows)
		if len(windows) == 0 {
			continue
		}
		read := &cohortHistoryRead{done: make(chan struct{})}
		jobs = append(jobs, job{windows: windows, read: read})
		pending[account] = read
	}
	// Start larger histories first so they can overlap reads for small accounts.
	sort.Slice(jobs, func(i, j int) bool { return len(jobs[i].windows) > len(jobs[j].windows) })
	queue := make(chan job, len(jobs))
	for _, j := range jobs {
		queue <- j
	}
	close(queue)
	for range min(2, len(jobs)) {
		go func() {
			for j := range queue {
				if ctx.Err() != nil {
					return
				}
				readCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				data, err := s.history.Load(readCtx, j.windows)
				cancel()
				j.read.result = cohortHistoryResult{data: data, err: err}
				close(j.read.done)
			}
		}()
	}
	return pending
}

// historicalQuote values one asset at a past snapshot from durable hourly
// history only. It never looks ahead or substitutes a current quote.
func historicalQuote(a consolev2.CoreAssetFact, data accountpricehistory.Dataset, available bool, asOf time.Time) Quote {
	if a.SettlementPrice != nil {
		return Priced(*a.SettlementPrice, "OFFICIAL_SETTLEMENT", asOf, a.SettlementAt)
	}
	if !available {
		return Unknown("history_not_synced")
	}
	asset := accountpricehistory.Asset{MarketSource: a.MarketSource, MarketID: a.MarketID, ConditionID: a.ConditionID, TokenID: a.TokenID, OutcomeIndex: a.OutcomeIndex, OutcomeName: a.OutcomeName}
	series := data.Series[asset.Key()]
	p, ok := accountpricehistory.PriceAt(series, asOf)
	if !ok {
		// Only a completed fetch covering the instant proves a real source gap.
		for _, c := range series.Coverage {
			if !asOf.Before(c.From) && !asOf.After(c.To) && (c.State == "complete" || c.State == "missing") {
				return Unknown("history_missing")
			}
		}
		return Unknown("history_not_synced")
	}
	source := "HISTORY_HOURLY"
	if p.Source == "OFFICIAL_SETTLEMENT" {
		source = "OFFICIAL_SETTLEMENT"
	}
	return Priced(p.Price, source, p.At.UTC(), p.SourceAt)
}
