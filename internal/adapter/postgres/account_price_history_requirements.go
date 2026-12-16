package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"slices"
	"time"

	history "github.com/UniPat-AI/trading_execution/internal/service/accountpricehistory"
	"github.com/UniPat-AI/trading_execution/internal/service/consolev2"
)

// Keep account ownership until the complete lot inventory has been checked.
// One invalid row excludes that account's entire event clock, including any
// valid lots that were read before it. Prices are still shared across owners.
type historyHoldingAccount struct {
	source     string
	identities map[string]bool
	invalid    bool
}

func (s *AccountPriceHistoryStore) holdingAccounts(ctx context.Context, now time.Time) (map[string]*historyHoldingAccount, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT l.execution_account_id, CASE WHEN l.external_adoption_id IS NOT NULL AND b.source='POLYMARKET_DATA_API' THEN 'POLYMARKET' ELSE COALESCE(NULLIF(UPPER(o.intent->>'market_source'),''),NULLIF(UPPER(o.venue),'')) END,l.market_id,l.condition_id,l.token_id,l.outcome_index,NULLIF(l.outcome_name,''),l.opened_at,CASE WHEN l.remaining_shares>0 THEN $1 ELSE COALESCE(h.sold_at,l.closed_at) END
 FROM position_lots l LEFT JOIN execution_orders o ON o.order_id=l.opening_order_id AND o.execution_account_id=l.execution_account_id
 LEFT JOIN execution_external_position_adoptions a ON a.external_adoption_id=l.external_adoption_id AND a.lot_id=l.lot_id
 LEFT JOIN execution_external_position_baselines b ON b.baseline_id=a.baseline_id
 LEFT JOIN historical_rebased_lot_sales h ON h.lot_id=l.lot_id WHERE l.opened_at<=$1 ORDER BY l.execution_account_id,l.lot_id LIMIT 100001`, now)

	if err != nil {
		return nil, err
	}
	defer rows.Close()
	accounts := map[string]*historyHoldingAccount{}
	count := 0
	for rows.Next() {
		var id string
		var a history.Asset
		var source sql.NullString
		var end sql.NullTime
		var from time.Time
		if err = rows.Scan(&id, &source, &a.MarketID, &a.ConditionID, &a.TokenID, &a.OutcomeIndex, &a.OutcomeName, &from, &end); err != nil {
			return nil, err
		}
		count++
		if count > consolev2.MaxCohortLots {
			return nil, fmt.Errorf("history target budget exceeded")
		}
		if id == "" || consolev2.ValidatePerformanceAccountID(id) != nil {
			return nil, fmt.Errorf("invalid history account identity")
		}
		account := accounts[id]
		if account == nil {
			if len(accounts) >= 1000 {
				return nil, fmt.Errorf("historical requirement account budget exceeded")
			}
			account = &historyHoldingAccount{source: source.String, identities: map[string]bool{}}
			accounts[id] = account
		}
		a.MarketSource = source.String
		if !source.Valid || account.source != source.String || !end.Valid || end.Time.Before(from) || a.Validate() != nil {
			account.invalid = true
			continue
		}
		account.identities[a.Key()] = true
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return accounts, nil
}

// Targets returns verified accounts' windows alongside IncompleteAccountsError
// for an isolated ledger gap. Never guess closing proceeds for the omitted lots.
func (s *AccountPriceHistoryStore) Targets(ctx context.Context, now time.Time) ([]history.Window, error) {
	accounts, err := s.holdingAccounts(ctx, now)
	if err != nil {
		return nil, err
	}
	if len(accounts) == 0 {
		return []history.Window{}, nil
	}
	managed := []consolev2.ManagedAccount{}
	invalid := 0
	for _, id := range slices.Sorted(maps.Keys(accounts)) {
		a := accounts[id]
		if a.invalid {
			invalid++
			continue
		}
		managed = append(managed, consolev2.ManagedAccount{ExecutionAccountID: id, MarketSource: a.source})
	}
	if len(managed) == 0 {
		return nil, &history.IncompleteAccountsError{InvalidHolding: invalid}
	}
	reader := consolev2.New(s.db, consolev2.RuntimeConfig{ManagedAccounts: managed, Now: func() time.Time { return now.UTC() }})
	facts, err := reader.CohortMetricFacts(ctx, consolev2.CohortFilter{AccountScope: "all"})
	if err != nil {
		return nil, err
	}
	if len(facts.Accounts)+len(facts.UnavailableAccounts) != len(managed) {
		return nil, fmt.Errorf("historical requirement account set changed")
	}
	for _, problem := range facts.UnavailableAccounts {
		if a := accounts[problem.ExecutionAccountID]; a == nil || a.invalid || a.source != problem.MarketSource {
			return nil, fmt.Errorf("unexpected history account exclusion")
		}
	}
	for _, fact := range facts.Accounts {
		id := fact.Metrics.ExecutionAccountID
		a := accounts[id]
		if a == nil || a.invalid || a.source != fact.Metrics.MarketSource {
			return nil, fmt.Errorf("unexpected history account")
		}
		for _, lot := range facts.Replay[id].Lots {
			asset := history.Asset{MarketSource: lot.Asset.MarketSource, MarketID: lot.Asset.MarketID, ConditionID: lot.Asset.ConditionID, TokenID: lot.Asset.TokenID, OutcomeIndex: lot.Asset.OutcomeIndex, OutcomeName: lot.Asset.OutcomeName}
			if !a.identities[asset.Key()] {
				return nil, fmt.Errorf("historical requirement identity differs from holdings")
			}
		}
	}
	targets, err := history.BuildRequirements(ctx, facts)
	if gap, ok := err.(*history.IncompleteAccountsError); ok {
		gap.InvalidHolding = invalid
	} else if err == nil && invalid > 0 {
		err = &history.IncompleteAccountsError{InvalidHolding: invalid}
	}
	return targets, err
}
