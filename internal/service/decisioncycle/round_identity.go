package decisioncycle

import (
	"strings"

	"github.com/UniPat-AI/trading_execution/internal/domain"
)

type roundMarket struct {
	venue      domain.MarketSource
	generation int64
	market     string
}

func roundMarketOf(p domain.Prediction) roundMarket {
	return roundMarket{p.MarketSource.Normalize(), p.GenerationID, strings.TrimSpace(p.MarketID)}
}

// No sibling result is required. Only if the snapshot already failed identity
// validation, isolate a conflicting Direct condition backed by unambiguous
// Sandbox evidence from the same strategy, venue, market and original round.
// Preserve all other validation errors and never fall back to an older row.
func selectRoutedPredictions(
	fresh []domain.Prediction, models []string, bindings []domain.StrategyExecutionBinding,
) ([]domain.Prediction, []domain.Prediction, error) {
	selected, err := domain.SelectEffectivePredictions(fresh, models)
	if err == nil {
		return selected, nil, nil
	}
	type strategyRound struct {
		strategy string
		roundMarket
	}
	conditions := make(map[strategyRound]string)
	for _, p := range fresh {
		if p.GenerationID <= 0 || p.SourceMode() != domain.PredictionSourceModeSandbox {
			continue
		}
		for _, b := range bindings {
			if !b.SelectsPrediction(p) {
				continue
			}
			k := strategyRound{b.StrategyID, roundMarketOf(p)}
			condition := strings.TrimSpace(p.ConditionID)
			if prev, ok := conditions[k]; ok && prev != condition {
				condition = ""
			}
			conditions[k] = condition
		}
	}
	keep := map[string]bool{}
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
		for _, p := range rows {
			if _, seen := keep[p.PredictionID]; !seen {
				latest = append(latest, p)
			}
			condition := conditions[strategyRound{b.StrategyID, roundMarketOf(p)}]
			keep[p.PredictionID] = keep[p.PredictionID] || p.SourceMode() != domain.PredictionSourceModeDirect || condition == "" || condition == strings.TrimSpace(p.ConditionID)
		}
	}
	var accepted, held []domain.Prediction
	for _, p := range latest {
		if keep[p.PredictionID] {
			accepted = append(accepted, p)
		} else {
			held = append(held, p)
		}
	}
	if len(held) == 0 {
		return nil, nil, err
	}
	selected, err = domain.SelectEffectivePredictions(accepted, models)
	return selected, held, err
}
