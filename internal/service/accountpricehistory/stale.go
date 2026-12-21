package accountpricehistory

// StalePMAsOf identifies legacy gaps. A marker alone never proves a price,
// and it must not suppress a fresh as_of lookup under the new policy.
const StalePMAsOf = "pm_stale_as_of"

func (c Coverage) IsStalePrice() bool {
	return c.State == "missing" && c.Reason == StalePMAsOf && c.From.Equal(c.To) && !c.From.IsZero() && !c.FetchedAt.Before(c.From)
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
