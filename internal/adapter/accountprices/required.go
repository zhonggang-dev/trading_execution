package accountprices

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	h "github.com/UniPat-AI/trading_execution/internal/service/accountpricehistory"
)

// FetchWithSeries repairs exactly the missing required samples. Existing facts
// are read-only seeds; only newly acquired points or extended proofs are saved.
func (s *Source) FetchWithSeries(ctx context.Context, w h.Window, seed h.Series) (h.Result, error) {
	if w.RefreshAt != nil {
		return s.refreshCompletedHour(ctx, w, seed)
	}
	if w.RequiredAt == nil {
		return s.FetchWithSettlements(ctx, w, seed.Settlements)
	}
	if err := w.Asset.Validate(); err != nil {
		return h.Result{}, err
	}
	if w.To.Before(w.From) || len(w.RequiredAt) > 10000 {
		return h.Result{}, fmt.Errorf("required sample budget exceeded")
	}
	known, err := h.MergeSettlements(nil, seed.Settlements, s.p.Now().UTC())
	if err != nil {
		return h.Result{}, err
	}
	combined := h.Series{Points: append([]h.Point(nil), seed.Points...), Settlements: known}
	h.SortSeries(&combined)
	original := make(map[h.Point]bool, len(seed.Points))
	for _, p := range seed.Points {
		original[p] = true
	}
	required := marks(w)
	need := false
	for _, at := range required {
		if _, ok := h.PriceAt(combined, at); !ok {
			need = true
			break
		}
	}
	warm := len(seed.Points) > 0
	stale := map[time.Time]bool{}
	if need && w.Asset.MarketSource == "POLYMARKET" {
		if !warm && w.To.Sub(w.From) <= 14*24*time.Hour {
			if err = s.pmHistory(ctx, w, &combined); err != nil {
				return h.Result{}, err
			}
			h.SortSeries(&combined)
		}
		triedSettlement := false
		for _, at := range required {
			if err = ctx.Err(); err != nil {
				return h.Result{}, err
			}
			if _, ok := h.PriceAt(combined, at); ok {
				continue
			}
			if stale[at], err = s.pmSample(ctx, w, at, &combined, &triedSettlement); err != nil {
				return h.Result{}, err
			}
		}
	} else if need {
		if !warm {
			if w.To.Sub(w.From) > 14*24*time.Hour {
				return h.Result{}, fmt.Errorf("cold required window exceeds budget")
			}
			err = s.kalshi(ctx, w, &combined)
		} else {
			no := false
			if w.Asset.OutcomeName == nil {
				return h.Result{}, fmt.Errorf("Kalshi outcome missing")
			}
			switch strings.ToLower(*w.Asset.OutcomeName) {
			case "no":
				no = true
			case "yes":
			default:
				return h.Result{}, fmt.Errorf("unknown Kalshi outcome")
			}
			name, index := "YES", 0
			if no {
				name, index = "NO", 1
			}
			if w.Asset.TokenID != "kalshi:"+w.Asset.MarketID+":"+name || (w.Asset.OutcomeIndex != nil && *w.Asset.OutcomeIndex != index) {
				return h.Result{}, fmt.Errorf("Kalshi outcome identity mismatch")
			}
			// The newest hour is refreshed first. A cached point after a
			// missing mark cannot seed a trade-based repair of that mark.
			// Load official candles for the prefix only, leaving later
			// anchors and the existing bounded trade repair intact.
			first := combined.Points[0].At
			prefix := sort.Search(len(required), func(i int) bool { return !required[i].Before(first) })
			if prefix > 0 {
				leading := w
				leading.RequiredAt = required[:prefix]
				leading.From, leading.To = required[0], required[prefix-1]
				if leading.To.Sub(leading.From) > 14*24*time.Hour {
					return h.Result{}, fmt.Errorf("cold required window exceeds budget")
				}
				if err = s.kalshi(ctx, leading, &combined); err != nil {
					return h.Result{}, err
				}
			}
			if prefix < len(required) {
				tail := w
				tail.RequiredAt = required[prefix:]
				err = s.fillKalshiGaps(ctx, tail, &combined, no)
			}
		}
		if err != nil {
			return h.Result{}, err
		}
	}
	combined.Settlements, err = h.MergeSettlements(combined.Settlements, nil, s.p.Now().UTC())
	if err != nil {
		return h.Result{}, err
	}
	h.SortSeries(&combined)
	result := h.Result{Window: w, Series: h.Series{Points: []h.Point{}, Settlements: combined.Settlements, Coverage: []h.Coverage{}}}
	for _, p := range combined.Points {
		if !original[p] {
			result.Series.Points = append(result.Series.Points, p)
		}
	}
	// Missing evidence applies to exact requested instants only. Keep
	// unresolved marks with other causes visible as hard failures.
	now := s.p.Now().UTC()
	ordinaryMissing := false
	for _, at := range required {
		if _, ok := h.PriceAt(combined, at); ok {
			continue
		}
		if !stale[at] {
			ordinaryMissing = true
			continue
		}
		result.Series.Coverage = append(result.Series.Coverage, h.Coverage{From: at, To: at, State: "missing", Reason: h.StalePMAsOf, FetchedAt: now})
	}
	if ordinaryMissing {
		result.Series.Coverage = append(result.Series.Coverage, h.Coverage{From: w.From, To: w.To, State: "missing", Reason: "missing_prices", FetchedAt: now})
	} else if len(result.Series.Coverage) == 0 {
		result.Series.Coverage = append(result.Series.Coverage, h.Coverage{From: w.From, To: w.To, State: "complete", FetchedAt: now})
	}
	return result, nil
}
