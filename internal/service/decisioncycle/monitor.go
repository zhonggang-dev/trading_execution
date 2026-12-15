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
	selected, _, err := selectRoutedPredictions(fresh, configuredPredictionModels(bindings), bindings)
	return selected, err
}
