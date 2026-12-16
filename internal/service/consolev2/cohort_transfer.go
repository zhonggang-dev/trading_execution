package consolev2

import (
	"context"
	"database/sql"
	"encoding/json"
	"math/big"
	"time"
)

// The receiving wallet's immutable ADD_RESIDUAL amendment records a complete
// transfer of the source lot's remaining position, not a sale. Match only
// that format. A plain adoption, unverified close, duplicate, or mismatched
// snapshot must leave the account's missing_disposition_evidence intact.
// Compare JSON values without casting untrusted fields to numeric or date.
const cohortTransferSQL = `
 WITH candidates AS (
  SELECT a.*, a.evidence#>>'{source_lot_before,lot_id}' AS source_lot,
         count(*) OVER (PARTITION BY a.evidence#>>'{source_lot_before,lot_id}') AS copies
  FROM execution_external_position_baseline_amendments a
  WHERE a.kind='ADD_RESIDUAL' AND a.observed_at<=$2
    AND a.evidence#>>'{source_lot_before,lot_id}' IN (SELECT jsonb_array_elements_text($1::jsonb))
 )
 SELECT l.lot_id, a.amendment_id, a.shares::text, a.observed_at
 FROM candidates a JOIN position_lots l ON l.lot_id=a.source_lot
 JOIN execution_accounts src ON src.execution_account_id=l.execution_account_id
 JOIN execution_accounts dst ON dst.execution_account_id=a.execution_account_id
 WHERE a.copies=1 AND src.execution_account_id<>dst.execution_account_id
   AND lower(src.wallet_address)<>lower(dst.wallet_address)
   AND lower(src.wallet_address) ~ '^0x[0-9a-f]{40}$' AND lower(dst.wallet_address) ~ '^0x[0-9a-f]{40}$'
   AND l.status='CLOSED' AND l.closed_at=a.observed_at AND l.remaining_shares=0 AND l.remaining_cost=0
   AND a.token_id=l.token_id AND a.condition_id=l.condition_id AND a.neg_risk=l.neg_risk
   AND a.outcome_index=l.outcome_index AND a.outcome_name=l.outcome_name
   AND a.shares>0 AND a.shares<=l.original_shares AND a.shares=trunc(a.shares,6)
   AND (a.evidence->>'transaction_hash') ~ '^0x[0-9a-f]{64}$'
   AND (a.evidence->>'block_hash') ~ '^0x[0-9a-f]{64}$'
   AND (a.evidence->>'log_index') ~ '^(0|[1-9][0-9]*)$'
   AND (a.evidence->>'block_number') ~ '^[1-9][0-9]*$'
   AND a.amendment_id='transfer:137:'||(a.evidence->>'transaction_hash')||':'||(a.evidence->>'log_index')
   AND a.evidence @> jsonb_build_object(
     'chain_id',137,'event','TransferSingle','contract','0x4d97dcd97ec945f40cf65f87097ace5ea0476045',
     'from',lower(src.wallet_address),'to',lower(dst.wallet_address),'wallet_address',lower(dst.wallet_address),
     'source_account',l.execution_account_id,'source_after','0','token_id',l.token_id,
     'units',a.shares*1000000,'chain_shares',trim_scale(a.shares)::text,
     'source_shares_delta',-a.shares,'cash_delta',0,'realized_pnl_delta',0,
     'transferred_basis',l.original_cost*a.shares/l.original_shares,
     'source_cost_delta',-(l.original_cost*a.shares/l.original_shares),
     'source_lot_before',jsonb_build_object(
       'lot_id',l.lot_id,'execution_account_id',l.execution_account_id,'market_id',l.market_id,
       'token_id',l.token_id,'condition_id',l.condition_id,'neg_risk',l.neg_risk,
       'outcome_index',l.outcome_index,'outcome_name',l.outcome_name,
       'opening_fill_key',l.opening_fill_key,'opening_order_id',l.opening_order_id,
       'original_shares',l.original_shares,'original_cost',l.original_cost,
       'remaining_shares',a.shares,'remaining_cost',l.original_cost*a.shares/l.original_shares,
       'status','OPEN','closed_at',NULL),
     'source_position_before',jsonb_build_object(
       'execution_account_id',l.execution_account_id,'market_id',l.market_id,
       'token_id',l.token_id,'condition_id',l.condition_id,'outcome_index',l.outcome_index,
       'outcome_name',l.outcome_name,'lifecycle_status','OPEN','reserved_shares',0,
       'total_shares',a.shares,'available_shares',a.shares,'cost_basis',l.original_cost*a.shares/l.original_shares))
`

func applyCohortTransfers(ctx context.Context, tx *sql.Tx, lots map[string]*cohortLot, now, asOf time.Time, flows int, events *[]cohortCashEvent) error {
	var ids []string
	for id, l := range lots {
		if l.asset.MarketSource == "POLYMARKET" && l.remainingShares.Sign() == 0 && l.closedShares.Cmp(l.originalShares) < 0 {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	raw, err := json.Marshal(ids)
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, cohortTransferSQL, string(raw), now)
	if err != nil {
		return dbUnavailable("cohort transfers", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, flow, shares string
		var at time.Time
		if err = rows.Scan(&id, &flow, &shares, &at); err != nil {
			return dbUnavailable("scan cohort transfer", err)
		}
		flows++
		l := lots[id]
		if flows > MaxCohortClosures || l == nil {
			return ErrUnavailable
		}
		qty, err := cohortNumber(shares)
		if err != nil || qty.Sign() <= 0 || at.Before(l.opened) || at.Before(l.lastDisposition) ||
			new(big.Rat).Add(l.closedShares, qty).Cmp(l.originalShares) != 0 {
			continue
		}
		l.closedShares.Add(l.closedShares, qty)
		if at.After(asOf) {
			continue
		}
		l.closedAsOf.Add(l.closedAsOf, qty)
		cost := new(big.Rat).Quo(new(big.Rat).Mul(l.principal, qty), l.originalShares)
		l.dispositions = append(l.dispositions, CohortReplayDisposition{ID: flow, At: at.UTC(), Shares: shares, GrossProceeds: "0", TransferOut: true})
		*events = append(*events, cohortCashEvent{at: at, phase: 1, id: flow + ":" + id, account: l.asset.ExecutionAccountID, delta: new(big.Rat).Neg(cost)})
	}
	return queryRowsError(rows, "cohort transfer rows")
}
