package decisioncycle

import (
	"strings"

	"github.com/UniPat-AI/trading_execution/internal/domain"
)

// selectRoutedPredictions keeps the normal snapshot validator as the authority.
// On a conflict only, a unique leader of the exact original generation can
// disqualify a cross-source follower with a different condition. Select the
// latest revision first so an older, matching revision never takes its place.
// A row shared with any other route must satisfy the global validator.
func selectRoutedPredictions(
	fresh []domain.Prediction, models []string, bindings []domain.StrategyExecutionBinding,
	leaders map[string]domain.StrategyExecutionBinding,
) ([]domain.Prediction, []domain.Prediction, error) {
	selected, err := domain.SelectEffectivePredictions(fresh, models)
	if err == nil || len(leaders) == 0 {
		return selected, nil, err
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
		leader, follows := leaders[b.ExecutionAccountID]
		var keys leaderPredictionIndex
		if follows && leader.PredictionSourceMode != b.PredictionSourceMode {
			keys = leaderPredictionKeys(fresh, leader)
		}
		for _, p := range rows {
			if _, seen := keep[p.PredictionID]; !seen {
				latest = append(latest, p)
			}
			condition := keys.rounds[roundMarketOf(p)]
			keep[p.PredictionID] = keep[p.PredictionID] || condition == "" || condition == strings.TrimSpace(p.ConditionID)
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
