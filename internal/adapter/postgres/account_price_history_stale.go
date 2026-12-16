package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	history "github.com/UniPat-AI/trading_execution/internal/service/accountpricehistory"
)

// Keep one retriable marker per verified sample. The broad "missing" projection
// cannot distinguish quiet hours from ordinary gaps in the same asset. Replace
// only instants explicitly revisited, never all instants in a sparse interval.
func saveStaleHistory(ctx context.Context, tx *sql.Tx, r history.Result, id int64) error {
	type marker struct {
		Key     string    `json:"key"`
		At      time.Time `json:"at"`
		Fetched time.Time `json:"fetched"`
	}
	var stale []marker
	var refreshed time.Time
	var terminal *time.Time
	for _, v := range r.Series.Settlements {
		if v.Source == "OFFICIAL_SETTLEMENT" && (terminal == nil || v.EffectiveAt.Before(*terminal)) {
			terminal = &v.EffectiveAt
		}
	}
	for _, c := range r.Series.Coverage {
		if refreshed.IsZero() || c.FetchedAt.Before(refreshed) {
			refreshed = c.FetchedAt
		}
		if c.Reason != history.StalePMAsOf {
			continue
		}
		if r.Window.Asset.MarketSource != "POLYMARKET" || !c.IsStalePrice() || r.Window.RequiredAt == nil || (terminal != nil && !c.From.Before(*terminal)) {
			return fmt.Errorf("invalid stale PM sample")
		}
		stale = append(stale, marker{history.StalePMAsOf + ":" + strconv.FormatInt(c.From.UnixNano(), 10), c.From, c.FetchedAt})
	}
	if r.Window.Asset.MarketSource != "POLYMARKET" || (terminal == nil && (refreshed.IsZero() || r.Window.RequiredAt == nil)) {
		return nil
	}
	samples := history.RequiredTimes(r.Window)
	if len(stale) > 0 {
		seen := make(map[int64]bool, len(samples))
		for _, at := range samples {
			seen[at.UnixNano()] = true
		}
		for _, mark := range stale {
			if !seen[mark.At.UnixNano()] {
				return fmt.Errorf("unexpected or repeated stale PM sample")
			}
			delete(seen, mark.At.UnixNano())
		}
	}
	key := r.Window.Asset.Key()
	raw, err := json.Marshal(samples)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `DELETE FROM account_price_history_coverage
      WHERE asset_key=$1 AND state='missing' AND window_from=window_to
       AND reason IN ('missing_prices',$2)
       AND (window_from >= $3::timestamptz OR
        (fetched_at <= $4 AND window_from IN (SELECT value::timestamptz FROM jsonb_array_elements_text($5::jsonb))))`,
		key, history.StalePMAsOf, terminal, refreshed, string(raw))
	if err != nil || len(stale) == 0 {
		return err
	}
	raw, err = json.Marshal(stale)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO account_price_history_coverage AS old
      (asset_key,coverage_key,window_from,window_to,state,reason,fetched_at,history_id)
      SELECT $1,m.key,m.at,m.at,'missing',$2,m.fetched,$3
      FROM jsonb_to_recordset($4::jsonb) AS m(key text,at timestamptz,fetched timestamptz)
      ON CONFLICT (asset_key,coverage_key) DO UPDATE SET fetched_at=EXCLUDED.fetched_at,history_id=EXCLUDED.history_id
      WHERE EXCLUDED.fetched_at>=old.fetched_at`, key, history.StalePMAsOf, id, string(raw))
	return err
}
