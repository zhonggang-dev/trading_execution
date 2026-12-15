package decisioncycle

import (
	"time"

	"github.com/UniPat-AI/trading_execution/internal/domain"
)

// EffectivePredictionsForMonitoring applies the exact production source,
// freshness and revision rules without projecting or executing a strategy.
// It deliberately shares the implementation used by Run.
func EffectivePredictionsForMonitoring(predictions []domain.Prediction, bindings []domain.StrategyExecutionBinding, freshAfter time.Time) ([]domain.Prediction, error) {
	fresh, err := filterAvailablePredictions(predictions, bindings, freshAfter)
	if err != nil {
		return nil, err
	}
	selected, _, err := selectRoutedPredictions(fresh, configuredPredictionModels(bindings), bindings, groupLeaders(bindings))
	return selected, err
}

// CrossSourceCoverage is observation only. Leader holds count toward model
// delivery, while the ready count describes which rows could enter strategy.
type CrossSourceCoverage struct {
	LeaderAccount         string
	Ready, Held, Expiring int
}

// CrossSourceCoverageForMonitoring uses every configured binding to find the
// leader (even a paused leader), and all fresh revisions for its evidence.
func CrossSourceCoverageForMonitoring(
	raw, effective []domain.Prediction, bindings []domain.StrategyExecutionBinding,
	now time.Time, lookback time.Duration,
) (map[string]CrossSourceCoverage, error) {
	leaders := groupLeaders(bindings)
	coverage := make(map[string]CrossSourceCoverage)
	for _, b := range bindings {
		leader, follower := leaders[b.ExecutionAccountID]
		if !follower || b.PredictionSourceMode == leader.PredictionSourceMode {
			continue
		}
		fresh, err := filterAvailablePredictions(raw, []domain.StrategyExecutionBinding{leader}, now.Add(-lookback))
		if err != nil {
			return nil, err
		}
		keys := leaderPredictionKeys(fresh, leader)
		rows := predictionsForBinding(effective, b)
		kept, reasons := keys.gate(rows, true, now, lookback)
		coverage[b.ExecutionAccountID] = CrossSourceCoverage{
			LeaderAccount: leader.ExecutionAccountID, Ready: len(kept), Held: len(rows) - len(kept),
			Expiring: reasons.expiresBeforeNextCycle,
		}
	}
	return coverage, nil
}
