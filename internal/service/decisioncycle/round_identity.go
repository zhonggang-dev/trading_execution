package decisioncycle

import (
	"strings"

	"github.com/UniPat-AI/trading_execution/internal/domain"
)

// Only predictions used exclusively by cross-source followers may be isolated.
// Keep the original snapshot validator authoritative for leaders, same-source
// routes and ambiguous revisions. Never substitute an older revision.
func selectRoutedPredictions(
	fresh []domain.Prediction, models []string, bindings []domain.StrategyExecutionBinding,
	leaders map[string]domain.StrategyExecutionBinding,
) ([]domain.Prediction, []domain.Prediction, error) {
	selected, err := domain.SelectEffectivePredictions(fresh, models)
	if err == nil || len(leaders) == 0 {
		return selected, nil, err
	}
	required := map[string]bool{}
	var latest []domain.Prediction
	for _, b := range bindings {
		var rows []domain.Prediction
		for _, p := range fresh {
			if b.SelectsPrediction(p) {
				rows = append(rows, p)
			}
		}
		rows, routeErr := domain.SelectEffectivePredictions(rows, models)
		if routeErr != nil {
			return nil, nil, err
		}
		leader, follows := leaders[b.ExecutionAccountID]
		crossSource := follows && leader.PredictionSourceMode != b.PredictionSourceMode
		for _, p := range rows {
			if _, seen := required[p.PredictionID]; !seen {
				latest = append(latest, p)
			}
			required[p.PredictionID] = required[p.PredictionID] || !crossSource
		}
	}

	// Market identity is global across revisions. This reference only rules
	// out conflicts; the normal gate still requires unique, exact round proof.
	type market struct {
		venue domain.MarketSource
		id    string
	}
	key := func(p domain.Prediction) market {
		return market{p.MarketSource.Normalize(), strings.TrimSpace(p.MarketID)}
	}
	reference := make(map[market]domain.Prediction)
	conflict := make(map[market]bool)
	for _, p := range latest {
		k := key(p)
		previous, exists := reference[k]
		if exists && !previous.SameMarketIdentity(p) {
			conflict[k] = true
		}
		if !exists || required[p.PredictionID] {
			reference[k] = p
		}
	}

	var accepted, held []domain.Prediction
	for _, p := range latest {
		k := key(p)
		ref := reference[k]
		// With no independent reference, conflicting early followers must
		// all wait. Do not choose a winner by model name or arrival order.
		if conflict[k] && !required[p.PredictionID] &&
			(!required[ref.PredictionID] || !ref.SameMarketIdentity(p)) {
			held = append(held, p)
		} else {
			accepted = append(accepted, p)
		}
	}
	if len(held) == 0 {
		return nil, nil, err
	}
	selected, err = domain.SelectEffectivePredictions(accepted, models)
	return selected, held, err
}
