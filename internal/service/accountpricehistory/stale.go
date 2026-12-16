package accountpricehistory

import "time"

// StalePMAsOf is a real, successful as-of read whose latest price is too
// old. It is evidence of a gap, never a price or a completed refresh.
const StalePMAsOf = "pm_stale_as_of"

// Retry old gaps at most daily during incremental sync. A different sample
// instant (including the next completed hour) always gets its own lookup.
const staleRecheckInterval = 24 * time.Hour

func (c Coverage) IsStalePrice() bool {
	return c.State == "missing" && c.Reason == StalePMAsOf && c.From.Equal(c.To) && !c.From.IsZero() && !c.FetchedAt.Before(c.From)
}

func recentStale(asset Asset, series Series, now time.Time) map[int64]bool {
	if asset.MarketSource != "POLYMARKET" {
		return nil
	}
	var marks map[int64]bool
	for _, c := range series.Coverage {
		if c.IsStalePrice() && !c.FetchedAt.After(now) && now.Sub(c.FetchedAt) < staleRecheckInterval {
			if marks == nil {
				marks = make(map[int64]bool)
			}
			marks[c.From.UnixNano()] = true
		}
	}
	return marks
}

// Count a window in the non-fatal subset only if every unresolved sample
// was positively classified, and its missing marker was saved.
func windowGaps(job Window, coverage []Coverage) (missing, staleOnly bool) {
	for _, c := range coverage {
		if c.State == "complete" {
			continue
		}
		if job.Asset.MarketSource != "POLYMARKET" || !c.IsStalePrice() || c.From.Before(job.From) || c.To.After(job.To) {
			return true, false
		}
		missing = true
	}
	return missing, missing
}
