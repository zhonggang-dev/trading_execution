package decisioncycle

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/domain"
	"github.com/UniPat-AI/trading_execution/internal/port"
	"github.com/UniPat-AI/trading_execution/internal/service/execution"
)

// fakePredictionSource 表示后端使用的 fakePredictionSource 类型。
type fakePredictionSource struct {
	snapshot domain.PredictionSnapshot
}

// fakePositionSource 表示后端使用的 fakePositionSource 类型。
type fakePositionSource struct {
	lots []domain.PositionLot
}

type accountPositionSource map[string][]domain.PositionLot

type quarantinePositionSource struct {
	calls           []string
	rejectedAccount string
}

// ListOpenLots 返回模拟数据源中的测试列表。
func (source fakePositionSource) ListOpenLots(context.Context, domain.StrategyExecutionContext) ([]domain.PositionLot, error) {
	return source.lots, nil
}

func (source accountPositionSource) ListOpenLots(_ context.Context, binding domain.StrategyExecutionContext) ([]domain.PositionLot, error) {
	return source[binding.ExecutionAccountID], nil
}

func (source *quarantinePositionSource) ListOpenLots(_ context.Context, binding domain.StrategyExecutionContext) ([]domain.PositionLot, error) {
	executionAccountID := binding.ExecutionAccountID
	source.calls = append(source.calls, executionAccountID)
	if executionAccountID == source.rejectedAccount {
		return nil, fmt.Errorf("quarantined account must not be queried")
	}
	return nil, nil
}

// Snapshot 返回模拟预测快照。
func (source fakePredictionSource) Snapshot(context.Context, time.Time, time.Duration) (domain.PredictionSnapshot, error) {
	return source.snapshot, nil
}

// fakeOrderBookSource 表示后端使用的 fakeOrderBookSource 类型。
type fakeOrderBookSource struct {
	mu sync.Mutex
	// targets are the targets of the last capture; calls holds every capture.
	targets []domain.BookTarget
	calls   [][]domain.BookTarget
	books   []domain.OrderBookSnapshot
}

type fakeOrderBookSnapshotRecorder struct {
	mu      sync.Mutex
	batches []domain.OrderBookSnapshotBatch
	err     error
}

func (recorder *fakeOrderBookSnapshotRecorder) ClaimBatch(
	_ context.Context,
	batch domain.OrderBookSnapshotBatch,
) (domain.OrderBookSnapshotBatch, bool, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if recorder.err != nil {
		return domain.OrderBookSnapshotBatch{}, false, recorder.err
	}
	recorder.batches = append(recorder.batches, batch)
	return batch, true, nil
}

// Capture 返回模拟行情快照。Like a real source it only returns books of the
// requested tokens; a token without a configured book is left to alignBooks.
func (source *fakeOrderBookSource) Capture(_ context.Context, _ time.Time, targets []domain.BookTarget) ([]domain.OrderBookSnapshot, error) {
	source.mu.Lock()
	defer source.mu.Unlock()
	source.targets = targets
	source.calls = append(source.calls, append([]domain.BookTarget(nil), targets...))
	requested := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		requested[target.TokenID] = struct{}{}
	}
	books := make([]domain.OrderBookSnapshot, 0, len(source.books))
	for _, book := range source.books {
		if _, wanted := requested[book.TokenID]; wanted {
			books = append(books, book)
		}
	}
	return books, nil
}

// fakeStrategy 表示后端使用的 fakeStrategy 类型。
type fakeStrategy struct {
	mu       sync.Mutex
	request  domain.StrategyDecisionRequest
	response domain.StrategyDecisionResponse
}

// matrixStrategy 表示后端使用的 matrixStrategy 类型。
type matrixStrategy struct {
	mu       sync.Mutex
	requests []domain.StrategyDecisionRequest
}

// contextHijackStrategy 表示后端使用的 contextHijackStrategy 类型。
type contextHijackStrategy struct{}

// Decide 记录策略输入并返回模拟决策。
func (contextHijackStrategy) Decide(_ context.Context, request domain.StrategyDecisionRequest) (domain.StrategyDecisionResponse, error) {
	responseContext := request.Context
	responseContext.ExecutionAccountID = "another-account"
	return domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		CycleID:       request.CycleID,
		InputID:       request.InputID,
		Context:       responseContext,
		DecidedAt:     request.DecisionAt.Add(time.Second),
		Evaluations:   []domain.StrategyEvaluation{},
	}, nil
}

// Decide 记录策略输入并返回模拟决策。
func (strategy *matrixStrategy) Decide(_ context.Context, request domain.StrategyDecisionRequest) (domain.StrategyDecisionResponse, error) {
	strategy.mu.Lock()
	strategy.requests = append(strategy.requests, request)
	strategy.mu.Unlock()
	evaluations := make([]domain.StrategyEvaluation, 0)
	for _, prediction := range request.Predictions {
		for _, outcome := range prediction.Outcomes {
			evaluations = append(evaluations, domain.StrategyEvaluation{
				DecisionID:   request.Context.StrategyID + ":" + prediction.PredictionID + ":" + outcome.TokenID,
				PredictionID: prediction.PredictionID,
				MarketID:     prediction.MarketID,
				ConditionID:  prediction.ConditionID,
				OutcomeIndex: outcome.Index,
				TokenID:      outcome.TokenID,
				Action:       domain.StrategyActionSkip,
				ReasonCode:   inputFailureReason(request, outcome.TokenID),
				Evidence:     domain.StrategyEvidence{Probability: outcome.Probability},
			})
			if evaluations[len(evaluations)-1].ReasonCode == "" {
				evaluations[len(evaluations)-1].ReasonCode = domain.StrategyReasonEdgeTooLow
			}
		}
	}
	return domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		CycleID:       request.CycleID,
		InputID:       request.InputID,
		Context:       request.Context,
		DecidedAt:     request.DecisionAt.Add(time.Second),
		Evaluations:   evaluations,
	}, nil
}

// Decide 记录策略输入并返回模拟决策。
func (strategy *fakeStrategy) Decide(_ context.Context, request domain.StrategyDecisionRequest) (domain.StrategyDecisionResponse, error) {
	strategy.mu.Lock()
	defer strategy.mu.Unlock()
	strategy.request = request
	strategy.response.CycleID = request.CycleID
	strategy.response.InputID = request.InputID
	strategy.response.Context = request.Context
	return strategy.response, nil
}

// fakeRecorder 表示后端使用的 fakeRecorder 类型。
type fakeRecorder struct {
	mu                       sync.Mutex
	inputs                   map[string]domain.StrategyDecisionRequest
	inputRecorded            bool
	outputRecorded           bool
	inputError               error
	deliveries               []domain.DecisionIntentDelivery
	requeueCalls             int
	claimAccountCalls        [][]string
	requeueAccountCalls      [][]string
	claimSideCalls           []domain.Side
	requeueSideCalls         []domain.Side
	claimedOutputs           []domain.StrategyDecisionResponse
	claimedIntents           []domain.OrderIntent
	claimedSubmissionEnabled []bool
	unresolvedCountError     error
}

// ClaimInput 模拟幂等认领并保存测试数据。
func (recorder *fakeRecorder) ClaimInput(_ context.Context, request domain.StrategyDecisionRequest) (domain.StrategyDecisionRequest, bool, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	recorder.inputRecorded = true
	if recorder.inputError == nil {
		if recorder.inputs == nil {
			recorder.inputs = make(map[string]domain.StrategyDecisionRequest)
		}
		if stored, exists := recorder.inputs[request.CycleID]; exists {
			if stored.InputID != request.InputID {
				return domain.StrategyDecisionRequest{}, false, port.ErrDecisionConflict
			}
			return stored, false, nil
		}
		recorder.inputs[request.CycleID] = request
	}
	return request, true, recorder.inputError
}

// FindInput returns the input claimed earlier for the cycle, like the
// PostgreSQL recorder does on a replay of the boundary.
func (recorder *fakeRecorder) FindInput(_ context.Context, cycleID string) (domain.StrategyDecisionRequest, bool, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	stored, found := recorder.inputs[cycleID]
	return stored, found, nil
}

func (recorder *fakeRecorder) HasOutput(_ context.Context, cycleID, inputID string) (bool, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	for _, out := range recorder.claimedOutputs {
		if out.CycleID == cycleID && out.InputID == inputID {
			return true, nil
		}
	}
	return false, nil
}

// ClaimOutput 模拟幂等认领并保存测试数据。
func (recorder *fakeRecorder) ClaimOutput(_ context.Context, response domain.StrategyDecisionResponse, intents []domain.OrderIntent, submissionEnabled bool) (domain.StrategyDecisionResponse, bool, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	recorder.outputRecorded = true
	recorder.claimedOutputs = append(recorder.claimedOutputs, response)
	recorder.claimedIntents = append(recorder.claimedIntents, intents...)
	recorder.claimedSubmissionEnabled = append(recorder.claimedSubmissionEnabled, submissionEnabled)
	if submissionEnabled && recorder.deliveries == nil {
		recorder.deliveries = make([]domain.DecisionIntentDelivery, len(intents))
		for index, intent := range intents {
			recorder.deliveries[index] = domain.DecisionIntentDelivery{
				CycleID: response.CycleID, ClientOrderID: intent.ClientOrderID,
				Sequence: index, Intent: intent, Status: domain.DecisionIntentPending,
			}
		}
	}
	return response, true, nil
}

func (recorder *fakeRecorder) CountUnresolvedIntentsForAccounts(_ context.Context, executionAccountIDs []string) (int, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	if recorder.unresolvedCountError != nil {
		return 0, recorder.unresolvedCountError
	}
	accounts := make(map[string]struct{}, len(executionAccountIDs))
	for _, accountID := range executionAccountIDs {
		accounts[accountID] = struct{}{}
	}
	count := 0
	for _, delivery := range recorder.deliveries {
		if delivery.Status != domain.DecisionIntentPending && delivery.Status != domain.DecisionIntentSubmitting {
			continue
		}
		if _, disabled := accounts[delivery.Intent.ExecutionAccountID]; disabled {
			count++
		}
	}
	return count, nil
}

type coverageBuyExitStrategy struct {
	mu       sync.Mutex
	requests []domain.StrategyDecisionRequest
}

func (strategy *coverageBuyExitStrategy) Decide(_ context.Context, request domain.StrategyDecisionRequest) (domain.StrategyDecisionResponse, error) {
	strategy.mu.Lock()
	strategy.requests = append(strategy.requests, request)
	strategy.mu.Unlock()
	evaluations := make([]domain.StrategyEvaluation, 0, len(request.Predictions)*2)
	for _, prediction := range request.Predictions {
		for _, outcome := range prediction.Outcomes {
			evaluation := domain.StrategyEvaluation{
				DecisionID:   request.CycleID + ":" + prediction.PredictionID + ":" + outcome.TokenID,
				PredictionID: prediction.PredictionID, MarketID: prediction.MarketID,
				ConditionID: prediction.ConditionID, OutcomeIndex: outcome.Index, TokenID: outcome.TokenID,
				Action: domain.StrategyActionSkip, ReasonCode: domain.StrategyReasonEdgeTooLow,
				Evidence: domain.StrategyEvidence{Probability: outcome.Probability},
			}
			if outcome.Index == 0 {
				evaluation.Action = domain.StrategyActionSubmit
				evaluation.ReasonCode = domain.StrategyReasonEntrySignal
				// Deliberately malformed: the Go coverage gate must audit this
				// proposal but never require or persist a BUY OrderIntent.
				evaluation.Order = nil
			}
			evaluations = append(evaluations, evaluation)
		}
	}
	exits := make([]domain.StrategyExit, 0, len(request.Positions))
	for _, position := range request.Positions {
		exits = append(exits, domain.StrategyExit{
			DecisionID: request.CycleID + ":exit:" + position.LotID,
			LotID:      position.LotID, TokenID: position.TokenID, ReasonCode: domain.StrategyReasonHold48H,
			Order: &domain.StrategyOrderParams{
				Side: domain.SideSell, Type: domain.OrderTypeLimit, WorstPrice: "0.49",
				Size: position.Shares, TimeInForce: domain.TimeInForceFOK,
			},
		})
	}
	return domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion, CycleID: request.CycleID, InputID: request.InputID,
		Context: request.Context, DecidedAt: request.DecisionAt.Add(time.Second),
		Evaluations: evaluations, Exits: exits,
	}, nil
}

func (recorder *fakeRecorder) ClaimPendingIntents(_ context.Context, activeAccountIDs []string, cycleID string, side domain.Side, limit int) ([]domain.DecisionIntentDelivery, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	recorder.claimAccountCalls = append(recorder.claimAccountCalls, append([]string(nil), activeAccountIDs...))
	recorder.claimSideCalls = append(recorder.claimSideCalls, side)
	active := make(map[string]struct{}, len(activeAccountIDs))
	for _, accountID := range activeAccountIDs {
		active[accountID] = struct{}{}
	}
	result := make([]domain.DecisionIntentDelivery, 0)
	for index := range recorder.deliveries {
		delivery := &recorder.deliveries[index]
		if delivery.Status != domain.DecisionIntentPending || (cycleID != "" && delivery.CycleID != cycleID) ||
			(side != "" && delivery.Intent.Side != side) || len(result) >= limit {
			continue
		}
		if _, enabled := active[delivery.Intent.ExecutionAccountID]; !enabled {
			continue
		}
		delivery.Status = domain.DecisionIntentSubmitting
		delivery.Attempt++
		result = append(result, *delivery)
	}
	return result, nil
}

func (recorder *fakeRecorder) RequeueStaleSubmitting(_ context.Context, activeAccountIDs []string, _ time.Time, side domain.Side, limit int) (int, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	recorder.requeueCalls++
	recorder.requeueAccountCalls = append(recorder.requeueAccountCalls, append([]string(nil), activeAccountIDs...))
	recorder.requeueSideCalls = append(recorder.requeueSideCalls, side)
	active := make(map[string]struct{}, len(activeAccountIDs))
	for _, accountID := range activeAccountIDs {
		active[accountID] = struct{}{}
	}
	requeued := 0
	for index := range recorder.deliveries {
		if requeued >= limit {
			break
		}
		delivery := &recorder.deliveries[index]
		if delivery.Status != domain.DecisionIntentSubmitting || (side != "" && delivery.Intent.Side != side) {
			continue
		}
		if _, enabled := active[delivery.Intent.ExecutionAccountID]; !enabled {
			continue
		}
		delivery.Status = domain.DecisionIntentPending
		delivery.ClaimedAt = nil
		requeued++
	}
	return requeued, nil
}

func (recorder *fakeRecorder) CompleteIntent(_ context.Context, clientOrderID string, attempt int, completion domain.DecisionIntentCompletion) error {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	for index := range recorder.deliveries {
		delivery := &recorder.deliveries[index]
		if delivery.ClientOrderID == clientOrderID && delivery.Attempt == attempt {
			delivery.Status = completion.Status
			delivery.OrderID = completion.OrderID
			delivery.OrderStatus = completion.OrderStatus
			delivery.LastError = completion.LastError
			return nil
		}
	}
	return port.ErrDecisionIntentConflict
}

func (recorder *fakeRecorder) ListIntents(_ context.Context, cycleID string) ([]domain.DecisionIntentDelivery, error) {
	recorder.mu.Lock()
	defer recorder.mu.Unlock()
	result := make([]domain.DecisionIntentDelivery, 0)
	for _, delivery := range recorder.deliveries {
		if delivery.CycleID == cycleID {
			result = append(result, delivery)
		}
	}
	return result, nil
}

// fakeExecutor 表示后端使用的 fakeExecutor 类型。
type fakeExecutor struct {
	mu      sync.Mutex
	intents []domain.OrderIntent
}

// Submit 记录模拟订单提交。
func (executor *fakeExecutor) Submit(_ context.Context, intent domain.OrderIntent) (execution.SubmitResult, error) {
	executor.mu.Lock()
	defer executor.mu.Unlock()
	executor.intents = append(executor.intents, intent)
	return execution.SubmitResult{Order: domain.Order{ID: "order-1", Intent: intent, Status: domain.OrderStatusAcknowledged}, Created: true}, nil
}

type fixedResultExecutor struct {
	result port.OrderSubmitResult
	err    error
}

type fixedSubmissionPolicy bool

func (policy fixedSubmissionPolicy) Enabled(domain.OrderIntent) bool { return bool(policy) }

func (executor fixedResultExecutor) Submit(context.Context, domain.OrderIntent) (port.OrderSubmitResult, error) {
	return executor.result, executor.err
}

func TestAlignBooksIsolatesInvalidMinimumOrderSize(t *testing.T) {
	observedAt := time.Date(2026, 8, 24, 9, 40, 1, 0, time.UTC)
	target := domain.BookTarget{
		MarketID: "market-1", ConditionID: "condition-1", OutcomeIndex: 0, TokenID: "token-1",
	}
	books, err := alignBooks([]domain.BookTarget{target}, []domain.OrderBookSnapshot{{
		MarketID: target.MarketID, ConditionID: target.ConditionID,
		OutcomeIndex: target.OutcomeIndex, TokenID: target.TokenID,
		Status: domain.OrderBookStatusOK, SourceAt: observedAt.Add(-time.Second),
		ObservedAt: observedAt, DepthLimit: domain.StrategyOrderBookDepth,
		TickSize: "0.01", MinOrderSize: "0",
		Bids: []domain.PriceLevel{{Price: "0.49", Size: "5"}},
		Asks: []domain.PriceLevel{{Price: "0.51", Size: "5"}},
	}}, observedAt)
	if err != nil {
		t.Fatalf("alignBooks: %v", err)
	}
	if len(books) != 1 {
		t.Fatalf("book count = %d, want 1", len(books))
	}
	book := books[0]
	if book.Status != domain.OrderBookStatusError || book.ErrorCode != "INVALID_MIN_ORDER_SIZE" {
		t.Fatalf("book status/error = %q/%q", book.Status, book.ErrorCode)
	}
	if !book.MinOrderSize.IsEmpty() || !book.BestBid.IsEmpty() || !book.BestAsk.IsEmpty() ||
		len(book.Bids) != 0 || len(book.Asks) != 0 {
		t.Fatalf("invalid market retained tradable metadata: %+v", book)
	}
}

func TestAlignBooksPreservesPositiveMinimumOrderSize(t *testing.T) {
	observedAt := time.Date(2026, 8, 24, 9, 40, 1, 0, time.UTC)
	target := domain.BookTarget{
		MarketID: "market-1", ConditionID: "condition-1", OutcomeIndex: 0, TokenID: "token-1",
	}
	books, err := alignBooks([]domain.BookTarget{target}, []domain.OrderBookSnapshot{{
		MarketID: target.MarketID, ConditionID: target.ConditionID,
		OutcomeIndex: target.OutcomeIndex, TokenID: target.TokenID,
		Status: domain.OrderBookStatusOK, SourceAt: observedAt.Add(-time.Second),
		ObservedAt: observedAt, DepthLimit: domain.StrategyOrderBookDepth,
		TickSize: "0.01", MinOrderSize: "5",
		Bids: []domain.PriceLevel{{Price: "0.49", Size: "5"}},
		Asks: []domain.PriceLevel{{Price: "0.51", Size: "5"}},
	}}, observedAt)
	if err != nil {
		t.Fatalf("alignBooks: %v", err)
	}
	if books[0].Status != domain.OrderBookStatusOK || books[0].MinOrderSize != "5" ||
		books[0].BestBid != "0.49" || books[0].BestAsk != "0.51" {
		t.Fatalf("valid market changed: %+v", books[0])
	}
}

func TestAlignBooksClearsPartialLevelsFromFailedCapture(t *testing.T) {
	observedAt := time.Date(2026, 9, 9, 6, 10, 1, 0, time.UTC)
	target := domain.BookTarget{
		MarketID: "market-1", ConditionID: "condition-1", OutcomeIndex: 0, TokenID: "token-1",
	}
	books, err := alignBooks([]domain.BookTarget{target}, []domain.OrderBookSnapshot{{
		MarketID: target.MarketID, ConditionID: target.ConditionID,
		OutcomeIndex: target.OutcomeIndex, TokenID: target.TokenID,
		Status: domain.OrderBookStatusError, ErrorCode: "CLOB_INVALID_ASK",
		SourceAt: observedAt.Add(-time.Second), ObservedAt: observedAt,
		DepthLimit: domain.StrategyOrderBookDepth,
		Bids:       []domain.PriceLevel{{Price: "0.49", Size: "5"}},
		Asks:       []domain.PriceLevel{},
	}}, observedAt)
	if err != nil {
		t.Fatal(err)
	}
	if len(books[0].Bids) != 0 || len(books[0].Asks) != 0 ||
		!books[0].BestBid.IsEmpty() || !books[0].BestAsk.IsEmpty() {
		t.Fatalf("failed book retained price levels: %#v", books[0])
	}
}

// TestRunBuildsFrozenInputAndExecutesRecordedStrategyOutput 验证 Run Builds Frozen Input And Executes Recorded Strategy Output 场景下的行为。
func TestRunBuildsFrozenInputAndExecutesRecordedStrategyOutput(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	bookSource := &fakeOrderBookSource{books: []domain.OrderBookSnapshot{{
		MarketID:     prediction.MarketID,
		ConditionID:  prediction.ConditionID,
		OutcomeIndex: 0,
		TokenID:      prediction.Outcomes[0].TokenID,
		Status:       domain.OrderBookStatusOK,
		SourceAt:     decisionAt.Add(2 * time.Second),
		ObservedAt:   decisionAt.Add(3 * time.Second),
		DepthLimit:   domain.StrategyOrderBookDepth,
		TickSize:     "0.01",
		MinOrderSize: "1",
		Bids:         []domain.PriceLevel{{Price: "0.48", Size: "10"}},
		Asks:         []domain.PriceLevel{{Price: "0.50", Size: "20"}},
	}}}
	strategy := &fakeStrategy{response: domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		DecidedAt:     decisionAt.Add(4 * time.Second),
		Evaluations: []domain.StrategyEvaluation{
			{
				DecisionID:   "pred-1:yes",
				PredictionID: prediction.PredictionID,
				MarketID:     prediction.MarketID,
				ConditionID:  prediction.ConditionID,
				OutcomeIndex: 0,
				TokenID:      prediction.Outcomes[0].TokenID,
				Action:       domain.StrategyActionSubmit,
				ReasonCode:   "ENTRY_SIGNAL",
				Evidence: domain.StrategyEvidence{
					Probability: 0.7,
					Edge:        "0.20",
					Metrics: map[string]string{
						"best_ask": "0.50", "near_logdiff_usd": "1.2", "rel_spread": "0.04",
						"MOM": "0.01", "MACD_SIGNAL": "0.02",
					},
				},
				Order: &domain.StrategyOrderParams{
					Side: domain.SideBuy, Type: domain.OrderTypeLimit, WorstPrice: "0.50", Size: "20", TimeInForce: domain.TimeInForceFOK,
				},
			},
			{
				DecisionID:   "pred-1:no",
				PredictionID: prediction.PredictionID,
				MarketID:     prediction.MarketID,
				ConditionID:  prediction.ConditionID,
				OutcomeIndex: 1,
				TokenID:      prediction.Outcomes[1].TokenID,
				Action:       domain.StrategyActionSkip,
				ReasonCode:   domain.StrategyReasonInvalidBook,
				Evidence:     domain.StrategyEvidence{Probability: 0.3},
			},
		},
	}}
	recorder := &fakeRecorder{}
	snapshotRecorder := &fakeOrderBookSnapshotRecorder{}
	executor := &fakeExecutor{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion:  domain.PredictionSnapshotSchemaVersion,
			SnapshotID:     "predsnap-1",
			DecisionAt:     decisionAt,
			CompletedAfter: decisionAt.Add(-3 * time.Hour),
			GeneratedAt:    decisionAt.Add(time.Second),
			Predictions:    []domain.Prediction{prediction},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(prediction, 1, 1),
			},
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              bookSource,
		SnapshotRecorder:             snapshotRecorder,
		Strategy:                     strategy,
		Recorder:                     recorder,
		Executor:                     executor,
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     []domain.StrategyExecutionBinding{testExecutionBinding()},
		Venue:                        "polymarket-paper",
		Now:                          func() time.Time { return decisionAt.Add(5 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(result.Runs) != 1 {
		t.Fatalf("runs = %#v, want one binding run", result.Runs)
	}
	run := result.Runs[0]
	if run.Response.EntryPolicy != nil || !run.EntrySubmissionEnabled || run.EntryBlockReason != "" {
		t.Fatalf("healthy entry policy = %#v/%v/%q, want backward-compatible enabled state", run.Response.EntryPolicy, run.EntrySubmissionEnabled, run.EntryBlockReason)
	}
	if len(bookSource.targets) != 2 || len(run.Request.OrderBooks) != 2 {
		t.Fatalf("targets = %#v, books = %#v, want both outcome tokens", bookSource.targets, run.Request.OrderBooks)
	}
	if len(snapshotRecorder.batches) != 1 || snapshotRecorder.batches[0].SnapshotCount != len(run.Request.OrderBooks) {
		t.Fatalf("saved shared batch count = %#v, want %d strategy orderbooks", snapshotRecorder.batches, len(run.Request.OrderBooks))
	}
	for index, book := range run.Request.OrderBooks {
		stored := snapshotRecorder.batches[0].Snapshots[index]
		if stored.MarketSource.Normalize() != book.MarketSource.Normalize() || stored.MarketID != book.MarketID ||
			stored.ConditionID != book.ConditionID || stored.TokenID != book.TokenID || stored.OutcomeIndex != book.OutcomeIndex ||
			!samePriceLevels(stored.Bids, book.Bids) || !samePriceLevels(stored.Asks, book.Asks) {
			t.Fatalf("stored snapshot %d does not match strategy orderbook: stored=%#v request=%#v", index, stored, book)
		}
	}
	if strings.TrimSpace(string(run.Request.OrderBooks[0].MarketSource)) != "" {
		t.Fatalf("legacy Polymarket strategy payload gained market_source: %#v", run.Request.OrderBooks[0])
	}
	if run.Request.OrderBooks[1].Status != domain.OrderBookStatusMissing {
		t.Fatalf("missing book = %#v, want explicit MISSING status", run.Request.OrderBooks[1])
	}
	if !recorder.inputRecorded || !recorder.outputRecorded || len(executor.intents) != 1 {
		t.Fatalf("recorded input/output = %v/%v, executed = %d", recorder.inputRecorded, recorder.outputRecorded, len(executor.intents))
	}
	if len(run.Intents) != 1 || run.Intents[0].DeliveryStatus != domain.DecisionIntentSubmitted || run.Intents[0].DeliveryAttempt != 1 {
		t.Fatalf("durable intent deliveries = %#v", run.Intents)
	}
	intent := executor.intents[0]
	if intent.ModelID != "test" || intent.StrategyID != domain.StrategyIDMultfactorV2 || intent.ExecutionAccountID != "account-test-v2" ||
		intent.OutcomeIndex == nil || *intent.OutcomeIndex != 0 || intent.OutcomeName != "Yes" ||
		intent.ExpectedNegRisk == nil || *intent.ExpectedNegRisk || intent.MarketSnapshotAt == nil ||
		!intent.MarketSnapshotAt.Equal(bookSource.books[0].SourceAt) || intent.SignalAt == nil ||
		!intent.SignalAt.Equal(strategy.response.DecidedAt) || intent.WorstPrice != "0.50" {
		t.Fatalf("execution market context = %#v", intent)
	}
	// 买入单经过冻结、投递、执行后仍带着本轮决策的 YES 盘口和 YES 概率。
	if intent.DecisionQuotes == nil || intent.DecisionQuotes.YesBid != "0.48" || intent.DecisionQuotes.YesAsk != "0.50" ||
		intent.DecisionQuotes.YesProbability != "0.7" {
		t.Fatalf("executed decision quotes = %#v", intent.DecisionQuotes)
	}
}

func samePriceLevels(left, right []domain.PriceLevel) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if !left[index].Price.Equal(right[index].Price) || !left[index].Size.Equal(right[index].Size) {
			return false
		}
	}
	return true
}

func TestRunSkipsQuarantinedBindingWhileOtherBindingSubmits(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	books := make([]domain.OrderBookSnapshot, 0, len(prediction.Outcomes))
	for _, outcome := range prediction.Outcomes {
		books = append(books, domain.OrderBookSnapshot{
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
			OutcomeIndex: outcome.Index, TokenID: outcome.TokenID, Status: domain.OrderBookStatusOK,
			SourceAt: decisionAt, ObservedAt: decisionAt.Add(time.Second),
			DepthLimit: domain.StrategyOrderBookDepth, TickSize: "0.01", MinOrderSize: "1",
			Bids: []domain.PriceLevel{{Price: "0.48", Size: "20"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
		})
	}
	strategy := &fakeStrategy{response: domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		DecidedAt:     decisionAt.Add(2 * time.Second),
		Evaluations: []domain.StrategyEvaluation{
			{
				DecisionID: "decision-submit", PredictionID: prediction.PredictionID,
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
				OutcomeIndex: 0, TokenID: prediction.Outcomes[0].TokenID,
				Action: domain.StrategyActionSubmit, ReasonCode: domain.StrategyReasonEntrySignal,
				Evidence: domain.StrategyEvidence{Probability: 0.7, Edge: "0.20", Metrics: map[string]string{
					"best_ask": "0.50", "near_logdiff_usd": "1.2", "rel_spread": "0.04",
					"MOM": "0.01", "MACD_SIGNAL": "0.02",
				}},
				Order: &domain.StrategyOrderParams{
					Side: domain.SideBuy, Type: domain.OrderTypeLimit, WorstPrice: "0.50",
					Size: "5", TimeInForce: domain.TimeInForceFOK,
				},
			},
			{
				DecisionID: "decision-skip", PredictionID: prediction.PredictionID,
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
				OutcomeIndex: 1, TokenID: prediction.Outcomes[1].TokenID,
				Action: domain.StrategyActionSkip, ReasonCode: domain.StrategyReasonInvalidBook,
				Evidence: domain.StrategyEvidence{Probability: 0.3},
			},
		},
	}}
	recorder := &fakeRecorder{}
	executor := &fakeExecutor{}
	positionSource := &quarantinePositionSource{rejectedAccount: "account-quarantined"}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "snapshot-quarantine",
			DecisionAt: decisionAt, GeneratedAt: decisionAt.Add(time.Second),
			Predictions: []domain.Prediction{prediction},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(prediction, 1, 1),
			},
		}},
		PositionSource: positionSource, OrderBookSource: &fakeOrderBookSource{books: books},
		Strategy: strategy,
		Recorder: recorder, Executor: executor, SubmitEnabled: true,
		SubmissionDisabledAccounts:   []string{"account-quarantined"},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{
			{PredictionModelID: prediction.Model.Name, ModelID: "test", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "account-active"},
			{PredictionModelID: prediction.Model.Name, ModelID: "test", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "account-quarantined"},
		},
		Venue: "polymarket-paper", Now: func() time.Time { return decisionAt.Add(5 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(result.Runs) != 2 || len(recorder.claimedOutputs) != 1 ||
		len(recorder.claimedSubmissionEnabled) != 1 {
		t.Fatalf("runs/outputs/modes = %d/%d/%#v", len(result.Runs), len(recorder.claimedOutputs), recorder.claimedSubmissionEnabled)
	}
	if !result.Runs[0].OrderSubmissionEnabled || result.Runs[0].AccountSubmissionDisabled ||
		result.Runs[1].OrderSubmissionEnabled || !result.Runs[1].AccountSubmissionDisabled ||
		!recorder.claimedSubmissionEnabled[0] {
		t.Fatalf("binding submission modes = %#v / %#v", result.Runs, recorder.claimedSubmissionEnabled)
	}
	if len(executor.intents) != 1 || executor.intents[0].ExecutionAccountID != "account-active" ||
		len(recorder.deliveries) != 1 || recorder.deliveries[0].Intent.ExecutionAccountID != "account-active" {
		t.Fatalf("executed=%#v deliveries=%#v, want active binding only", executor.intents, recorder.deliveries)
	}
	if len(result.Runs[1].Intents) != 0 || result.Runs[1].Error != nil ||
		result.Runs[1].Request.CycleID != "" || result.Runs[1].Response.CycleID != "" {
		t.Fatalf("quarantined run = %#v, want skipped binding and no error", result.Runs[1])
	}
	if len(positionSource.calls) != 1 || positionSource.calls[0] != "account-active" ||
		strategy.request.Context.ExecutionAccountID != "account-active" {
		t.Fatalf("quarantined dependencies were called: positions=%#v strategy=%#v", positionSource.calls, strategy.request.Context)
	}
}

// TestRunRoutesIndependentModelMarketsIntoFourWallets verifies that each
// available (Market, source model) result is routed only to that model's two
// strategy wallets. No cross-model Market coverage is required.
func TestRunRoutesIndependentModelMarketsIntoFourWallets(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	echoPrediction := validPrediction(decisionAt)
	echoPrediction.PredictionID = "pred-echo"
	echoPrediction.Model.Name = "echo-producer-v7"
	echoPrediction.MarketID = "market-echo"
	echoPrediction.ConditionID = "condition-echo"
	echoPrediction.Outcomes[0].TokenID = "echo-yes"
	echoPrediction.Outcomes[1].TokenID = "echo-no"
	maskedPrediction := validPrediction(decisionAt)
	maskedPrediction.PredictionID = "pred-masked"
	maskedPrediction.SourceJobID = "job-masked"
	maskedPrediction.SandboxID = "sandbox-gemini"
	maskedPrediction.Model.Name = "gemini-3.6-flash"
	maskedPrediction.MarketID = "market-gemini"
	maskedPrediction.ConditionID = "condition-gemini"
	maskedPrediction.Outcomes[0].TokenID = "gemini-yes"
	maskedPrediction.Outcomes[1].TokenID = "gemini-no"
	predictions := []domain.Prediction{echoPrediction, maskedPrediction}
	bindings := fourWalletBindings()
	bookSource := &fakeOrderBookSource{}
	strategy := &matrixStrategy{}
	snapshotRecorder := &fakeOrderBookSnapshotRecorder{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-matrix",
			DecisionAt:    decisionAt,
			Predictions:   predictions,
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              bookSource,
		SnapshotRecorder:             snapshotRecorder,
		Strategy:                     strategy,
		Recorder:                     &fakeRecorder{},
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     bindings,
		Venue:                        "polymarket-paper",
		Now:                          func() time.Time { return decisionAt.Add(2 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(result.Runs) != 4 || len(strategy.requests) != 4 {
		t.Fatalf("runs/requests = %d/%d, want 4/4", len(result.Runs), len(strategy.requests))
	}
	if len(bookSource.calls) != 4 {
		t.Fatalf("orderbook captures = %d, want one per account", len(bookSource.calls))
	}
	if len(snapshotRecorder.batches) != 4 {
		t.Fatalf("orderbook batches = %#v, want one per account", snapshotRecorder.batches)
	}
	for _, batch := range snapshotRecorder.batches {
		wantMarket := "market-echo"
		if batch.ExecutionAccountID == "wallet-2" || batch.ExecutionAccountID == "wallet-3" {
			wantMarket = "market-gemini"
		}
		if batch.SnapshotCount != 2 || batch.Snapshots[0].MarketID != wantMarket || batch.Snapshots[1].MarketID != wantMarket {
			t.Fatalf("batch of %s = %#v, want only the two %s outcomes", batch.ExecutionAccountID, batch, wantMarket)
		}
	}
	seenAccounts := make(map[string]struct{}, 4)
	for _, request := range strategy.requests {
		if len(request.Predictions) != 1 || request.Predictions[0].Model.Name != request.Context.ModelID {
			t.Fatalf("request mixes model predictions: %#v", request)
		}
		if request.Context.ModelID == "echo" && request.Predictions[0].MarketID != "market-echo" {
			t.Fatalf("echo received another model's market: %#v", request.Predictions)
		}
		if request.Context.ModelID == "gemini_masked" &&
			(request.Predictions[0].MarketID != "market-gemini" ||
				request.Predictions[0].SandboxID != "sandbox-gemini") {
			t.Fatalf("gemini_masked did not receive the Sandbox result: %#v", request.Predictions)
		}
		if request.CycleID != request.Context.ExecutionAccountID+":"+decisionAt.Format("20060102T150405Z") {
			t.Fatalf("cycle_id = %q", request.CycleID)
		}
		seenAccounts[request.Context.ExecutionAccountID] = struct{}{}
	}
	if len(seenAccounts) != 4 {
		t.Fatalf("execution accounts = %#v, want four isolated accounts", seenAccounts)
	}
	if predictions[0].Model.Name != "echo-producer-v7" || predictions[1].Model.Name != "gemini-3.6-flash" {
		t.Fatalf("source snapshot was mutated: %#v", predictions)
	}
}

func TestRunSnapshotPersistenceFailureBlocksNewStrategyButRecoversOldIntents(t *testing.T) {
	decisionAt := time.Date(2026, 9, 9, 6, 0, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	strategy := &matrixStrategy{}
	executor := &fakeExecutor{}
	recorder := &fakeRecorder{deliveries: []domain.DecisionIntentDelivery{{
		CycleID: "old-cycle", ClientOrderID: "old-intent",
		Intent: domain.OrderIntent{
			ClientOrderID: "old-intent", ExecutionAccountID: "account-test-v2", Side: domain.SideBuy,
		},
		Status: domain.DecisionIntentPending,
	}}}
	snapshotRecorder := &fakeOrderBookSnapshotRecorder{err: errors.New("postgres unavailable")}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-persist-failure",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{prediction},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		SnapshotRecorder: snapshotRecorder, Strategy: strategy, Recorder: recorder,
		Executor: executor, SubmitEnabled: true, RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{testExecutionBinding()}, Venue: "polymarket-paper",
		Now: func() time.Time { return decisionAt.Add(time.Second) },
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err == nil || !strings.Contains(err.Error(), "claim orderbook snapshot batch of account-test-v2") {
		t.Fatalf("Run() error = %v", err)
	}
	if len(result.Runs) != 1 || result.Runs[0].FailureStage != FailureStageOrderBooks || result.Runs[0].Error == nil {
		t.Fatalf("runs = %#v, want the account stopped at its orderbook batch", result.Runs)
	}
	if len(strategy.requests) != 0 || recorder.inputRecorded || recorder.outputRecorded {
		t.Fatalf("new strategy work after snapshot failure: strategy=%d input=%t output=%t",
			len(strategy.requests), recorder.inputRecorded, recorder.outputRecorded)
	}
	if len(executor.intents) != 1 || executor.intents[0].ClientOrderID != "old-intent" ||
		recorder.requeueCalls == 0 || len(recorder.claimAccountCalls) == 0 {
		t.Fatalf("old intent was not recovered before snapshot failure: intents=%#v requeues=%d claims=%d",
			executor.intents, recorder.requeueCalls, len(recorder.claimAccountCalls))
	}
}

func TestRunStillCallsAllFourWalletsWhenOneModelHasNoMarket(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	prediction.Model.Name = "echo-producer-v7"
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-one-model",
			DecisionAt:    decisionAt,
			Predictions:   []domain.Prediction{prediction},
		}},
		PositionSource:  fakePositionSource{},
		OrderBookSource: &fakeOrderBookSource{},
		Strategy:        strategy,
		Recorder:        &fakeRecorder{},
		Bindings:        fourWalletBindings(),
		Venue:           "polymarket-paper",
		Now:             func() time.Time { return decisionAt.Add(2 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(result.Runs) != 4 || len(strategy.requests) != 4 {
		t.Fatalf("runs/requests = %d/%d, want 4/4", len(result.Runs), len(strategy.requests))
	}
	maskedCalls := 0
	for _, request := range strategy.requests {
		if request.Context.ModelID != "gemini_masked" {
			continue
		}
		maskedCalls++
		if len(request.Predictions) != 0 {
			t.Fatalf("empty masked route received predictions: %#v", request.Predictions)
		}
	}
	if maskedCalls != 2 {
		t.Fatalf("gemini_masked calls = %d, want 2", maskedCalls)
	}
}

func TestRunRoutesAvailableModelWithoutBlockingOnMissingOtherModel(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	prediction.Model.Name = "echo-producer-v7"
	missingModel := prediction
	missingModel.PredictionID = "pred-gemini-pending"
	missingModel.SourceJobID = "job-gemini-pending"
	missingModel.Model.Name = "gemini-3.6-flash"
	expectations := []domain.PredictionExpectation{
		completedPredictionExpectation(prediction, 1, 1),
		pendingPredictionExpectation(missingModel, 1, 1),
	}
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion:       domain.PredictionSnapshotSchemaVersion,
			SnapshotID:          "predsnap-incomplete-model-matrix",
			DecisionAt:          decisionAt,
			Predictions:         []domain.Prediction{prediction},
			ExpectedPredictions: expectations,
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     strategy,
		Recorder:                     &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings:                     fourWalletBindings(),
		Venue:                        "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(result.Runs) != 4 || len(strategy.requests) != 4 {
		t.Fatalf("runs/strategy requests = %d/%d, want four position-exit-capable calls", len(result.Runs), len(strategy.requests))
	}
	for _, run := range result.Runs {
		switch run.Context.ModelID {
		case "echo":
			if run.PredictionCount != 1 || !run.EntrySubmissionEnabled || run.EntryBlockReason != "" {
				t.Fatalf("echo run = %#v, want one independently usable result", run)
			}
		case "gemini_masked":
			if run.PredictionCount != 0 || run.EntrySubmissionEnabled ||
				run.EntryBlockReason != domain.StrategyEntryBlockIncompleteModelCoverage {
				t.Fatalf("Gemini run = %#v, want only its empty binding blocked", run)
			}
		default:
			t.Fatalf("unexpected run context %#v", run.Context)
		}
	}
}

func TestSourceModeMismatchSubmitsExitButNeverBuy(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	// This is a Direct row for a model configured as SANDBOX below. It must not
	// satisfy model coverage even though every other prediction field is valid.
	prediction.Model.Name = "gemini-3.6-flash"
	bindings := []domain.StrategyExecutionBinding{
		{PredictionModelID: "gemini-3.6-flash", ModelID: "gemini_masked", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "wallet-2"},
	}
	outcomeIndex := 0
	negRisk := false
	positions := accountPositionSource{
		"wallet-2": {{
			LotID: "lot-wallet-2-1", ExecutionAccountID: "wallet-2", MarketID: prediction.MarketID,
			ConditionID: prediction.ConditionID, TokenID: prediction.Outcomes[0].TokenID,
			OutcomeIndex: &outcomeIndex, OutcomeName: prediction.Outcomes[0].Name, NegRisk: &negRisk,
			ModelID: "gemini_masked", StrategyID: domain.StrategyIDMultfactorV1,
			RemainingShares: "12.50", AverageEntryPrice: "0.40", Status: domain.PositionLotOpen,
			OpenedAt: decisionAt.Add(-49 * time.Hour),
		}},
	}
	books := make([]domain.OrderBookSnapshot, 0, 1)
	for _, outcome := range prediction.Outcomes[:1] {
		books = append(books, domain.OrderBookSnapshot{
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
			OutcomeIndex: outcome.Index, TokenID: outcome.TokenID, Status: domain.OrderBookStatusOK,
			SourceAt: decisionAt, ObservedAt: decisionAt.Add(time.Second),
			DepthLimit: domain.StrategyOrderBookDepth, TickSize: "0.01", MinOrderSize: "1",
			Bids: []domain.PriceLevel{{Price: "0.49", Size: "20"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
		})
	}
	recorder := &fakeRecorder{}
	snapshotRecorder := &fakeOrderBookSnapshotRecorder{}
	executor := &fakeExecutor{}
	strategy := &coverageBuyExitStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-entry-gate",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{prediction},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(prediction, 1, 1),
			},
		}},
		PositionSource: positions, OrderBookSource: &fakeOrderBookSource{books: books},
		SnapshotRecorder: snapshotRecorder, Strategy: strategy, Recorder: recorder,
		Executor: executor, SubmitEnabled: true, RequireCompleteModelCoverage: true,
		Bindings: bindings, Venue: "polymarket-paper", Now: func() time.Time { return decisionAt.Add(2 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(result.Runs) != 1 || len(strategy.requests) != 1 {
		t.Fatalf("runs/requests = %d/%d, want one binding", len(result.Runs), len(strategy.requests))
	}
	if len(executor.intents) != 1 || executor.intents[0].Side != domain.SideSell || executor.intents[0].TargetLotID != "lot-wallet-2-1" {
		t.Fatalf("executed intents = %#v, want only safe SELL exit", executor.intents)
	}
	if len(recorder.claimedIntents) != 1 || recorder.claimedIntents[0].Side != domain.SideSell {
		t.Fatalf("durable intents = %#v, want no BUY", recorder.claimedIntents)
	}
	if len(recorder.claimedOutputs) != 1 {
		t.Fatalf("recorded outputs = %d, want one blocked binding decision", len(recorder.claimedOutputs))
	}
	if len(snapshotRecorder.batches) != 1 || snapshotRecorder.batches[0].SnapshotCount != 1 ||
		snapshotRecorder.batches[0].Snapshots[0].TokenID != prediction.Outcomes[0].TokenID {
		t.Fatalf("position-only shared batch = %#v", snapshotRecorder.batches)
	}
	for index, output := range recorder.claimedOutputs {
		if output.EntryPolicy == nil || output.EntryPolicy.Enabled ||
			output.EntryPolicy.BlockReason != domain.StrategyEntryBlockIncompleteModelCoverage {
			t.Fatalf("output %d entry policy = %#v", index, output.EntryPolicy)
		}
	}
}

func TestAccountEntryGateCallsMainStrategyWithPositionAndSubmitsExitButNeverBuy(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	prediction.Model.Name = "echo-producer-v7"
	outcomeIndex := 0
	negRisk := false
	positions := accountPositionSource{
		"main": {{
			LotID: "lot-main-1", ExecutionAccountID: "main", MarketID: prediction.MarketID,
			ConditionID: prediction.ConditionID, TokenID: prediction.Outcomes[0].TokenID,
			OutcomeIndex: &outcomeIndex, OutcomeName: prediction.Outcomes[0].Name, NegRisk: &negRisk,
			ModelID: "echo", StrategyID: domain.StrategyIDMultfactorV1,
			RemainingShares: "12.50", AverageEntryPrice: "0.40", Status: domain.PositionLotOpen,
			OpenedAt: decisionAt.Add(-49 * time.Hour),
		}},
	}
	books := make([]domain.OrderBookSnapshot, 0, 1)
	for _, outcome := range prediction.Outcomes[:1] {
		books = append(books, domain.OrderBookSnapshot{
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
			OutcomeIndex: outcome.Index, TokenID: outcome.TokenID, Status: domain.OrderBookStatusOK,
			SourceAt: decisionAt, ObservedAt: decisionAt.Add(time.Second),
			DepthLimit: domain.StrategyOrderBookDepth, TickSize: "0.01", MinOrderSize: "1",
			Bids: []domain.PriceLevel{{Price: "0.49", Size: "20"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
		})
	}
	recorder := &fakeRecorder{}
	executor := &fakeExecutor{}
	strategy := &coverageBuyExitStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-sell-only",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{prediction},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(prediction, 1, 1),
			},
		}},
		PositionSource: positions, OrderBookSource: &fakeOrderBookSource{books: books},
		Strategy: strategy, Recorder: recorder,
		Executor: executor, SubmitEnabled: true, EntryDisabledAccounts: []string{"main"},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{{
			PredictionModelID: "echo-producer-v7", ModelID: "echo",
			StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main",
		}},
		Venue: "polymarket-paper", Now: func() time.Time { return decisionAt.Add(2 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(executor.intents) != 1 || executor.intents[0].Side != domain.SideSell ||
		executor.intents[0].TargetLotID != "lot-main-1" {
		t.Fatalf("executed intents = %#v, want only SELL", executor.intents)
	}
	if len(recorder.claimedIntents) != 1 || recorder.claimedIntents[0].Side != domain.SideSell {
		t.Fatalf("durable intents = %#v, want no BUY", recorder.claimedIntents)
	}
	if len(result.Runs) != 1 || result.Runs[0].EntrySubmissionEnabled ||
		result.Runs[0].EntryBlockReason != domain.StrategyEntryBlockSubmissionDisabled {
		t.Fatalf("binding run = %#v, want operator sell-only gate", result.Runs)
	}
	if len(recorder.claimedOutputs) != 1 || recorder.claimedOutputs[0].EntryPolicy == nil ||
		recorder.claimedOutputs[0].EntryPolicy.BlockReason != domain.StrategyEntryBlockSubmissionDisabled {
		t.Fatalf("recorded output policy = %#v", recorder.claimedOutputs)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 0 ||
		len(strategy.requests[0].Positions) != 1 || strategy.requests[0].Positions[0].LotID != "lot-main-1" {
		t.Fatalf("main sell-only strategy request = %#v", strategy.requests)
	}
}

func TestAccountEntryGateRoutesOnlyV41FlashPredictionsToWallet6AndWallet7(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	maskedPrediction := validPrediction(decisionAt)
	maskedPrediction.PredictionID = "pred-masked-entry"
	maskedPrediction.SourceJobID = "job-masked-entry"
	maskedPrediction.SandboxID = "sandbox-v41-flash"
	maskedPrediction.Model.Name = "v4.1 flash"
	oldQwenPrediction := maskedPrediction
	oldQwenPrediction.PredictionID = "pred-old-qwen"
	oldQwenPrediction.SourceJobID = "job-old-qwen"
	oldQwenPrediction.SandboxID = "sandbox-qwen"
	oldQwenPrediction.Model.Name = "qwen"
	oldGeminiPrediction := maskedPrediction
	oldGeminiPrediction.PredictionID = "pred-old-gemini"
	oldGeminiPrediction.SourceJobID = "job-old-gemini"
	oldGeminiPrediction.SandboxID = "sandbox-gemini"
	oldGeminiPrediction.Model.Name = "gemini-3.6-flash"
	// wallet-6 and wallet-7 lead their strategy groups; the sell-only echo
	// accounts follow and have no BUY predictions to gate.
	bindings := []domain.StrategyExecutionBinding{
		{PredictionModelID: "v4.1 flash", ModelID: "deepseek_masked", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "wallet-6"},
		{PredictionModelID: "v4.1 flash", ModelID: "deepseek_masked", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-7"},
		{PredictionModelID: "echo-producer-v7", ModelID: "echo", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "main"},
		{PredictionModelID: "echo-producer-v7", ModelID: "echo", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "wallet-1"},
	}
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-wallet67-entry",
			DecisionAt:    decisionAt,
			Predictions:   []domain.Prediction{maskedPrediction, oldQwenPrediction, oldGeminiPrediction},
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     strategy,
		Recorder:                     &fakeRecorder{},
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		EntryDisabledAccounts:        []string{"main", "wallet-1"},
		RequireCompleteModelCoverage: true,
		Bindings:                     bindings,
		PredictionSourceModes: map[string]domain.PredictionSourceMode{
			"echo-producer-v7": domain.PredictionSourceModeDirect,
			"v4.1 flash":       domain.PredictionSourceModeSandbox,
		},
		Venue: "polymarket-paper",
		Now:   func() time.Time { return decisionAt.Add(2 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error=%v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error=%v", runErr)
	}
	if len(result.Runs) != 4 || len(strategy.requests) != 4 {
		t.Fatalf("runs/requests=%d/%d", len(result.Runs), len(strategy.requests))
	}
	for index, request := range strategy.requests {
		run := result.Runs[index]
		switch request.Context.ExecutionAccountID {
		case "main", "wallet-1":
			if len(request.Predictions) != 0 || run.EntrySubmissionEnabled || run.EntryBlockReason != domain.StrategyEntryBlockSubmissionDisabled {
				t.Fatalf("sell-only retained request/run=%#v/%#v", request, run)
			}
		case "wallet-6", "wallet-7":
			if len(request.Predictions) != 1 || !run.EntrySubmissionEnabled || run.EntryBlockReason != "" ||
				request.Predictions[0].Model.Name != "deepseek_masked" || request.Predictions[0].PredictionID != maskedPrediction.PredictionID {
				t.Fatalf("wallet67 entry request/run=%#v/%#v", request, run)
			}
		default:
			t.Fatalf("unexpected account %q", request.Context.ExecutionAccountID)
		}
	}
}

func TestRunSelectsLatestPITProbabilityForSameMarketAndModel(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	first := validPrediction(decisionAt)
	first.Model.Name = "echo-producer-v7"
	second := first
	second.Outcomes = append([]domain.PredictionOutcome(nil), first.Outcomes...)
	second.PredictionID = "pred-2"
	second.SourceJobID = "job-2"
	second.PredictionAsOf = decisionAt.Add(-20 * time.Minute)
	second.CompletedAt = decisionAt.Add(-8 * time.Minute)
	second.AvailableAt = decisionAt.Add(-7 * time.Minute)
	second.Outcomes[0].Probability = 0.8
	second.Outcomes[1].Probability = 0.2
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-duplicate-market-model",
			DecisionAt:    decisionAt,
			Predictions:   []domain.Prediction{first, second},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(first, 1, 1),
				completedPredictionExpectation(second, 2, 2),
			},
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     strategy,
		Recorder:                     &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{{
			PredictionModelID: "echo-producer-v7", ModelID: "echo",
			StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main",
		}},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := service.Run(context.Background(), decisionAt); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 1 ||
		strategy.requests[0].Predictions[0].PredictionID != "pred-2" ||
		strategy.requests[0].Predictions[0].Outcomes[0].Probability != 0.8 {
		t.Fatalf("effective predictions = %#v, want only newest PIT row", strategy.requests)
	}
}

func TestRunRoutesLatestCompletedResultWithoutManifestDependency(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	expected := validPrediction(decisionAt)
	expected.Model.Name = "echo-producer-v7"
	newerResult := expected
	newerResult.Outcomes = append([]domain.PredictionOutcome(nil), expected.Outcomes...)
	newerResult.PredictionID = "pred-newer-result"
	newerResult.SourceJobID = "job-newer-result"
	newerResult.PredictionAsOf = decisionAt.Add(-5 * time.Minute)
	newerResult.CompletedAt = decisionAt.Add(-4 * time.Minute)
	newerResult.AvailableAt = decisionAt.Add(-3 * time.Minute)
	newerResult.Outcomes[0].Probability = 0.9
	newerResult.Outcomes[1].Probability = 0.1
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-manifest-authority",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{newerResult, expected},
			ExpectedPredictions: []domain.PredictionExpectation{completedPredictionExpectation(expected, 1, 1)},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{{
			PredictionModelID: "echo-producer-v7", ModelID: "echo",
			StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main",
		}},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := service.Run(context.Background(), decisionAt); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 1 ||
		strategy.requests[0].Predictions[0].PredictionID != newerResult.PredictionID {
		t.Fatalf("routed predictions = %#v, want latest completed result row", strategy.requests)
	}
}

func TestRunDirectModeIgnoresNewerSandboxResult(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	direct := validPrediction(decisionAt)
	direct.Model.Name = "echo-producer-v7"
	sandbox := direct
	sandbox.Outcomes = append([]domain.PredictionOutcome(nil), direct.Outcomes...)
	sandbox.PredictionID = "pred-sandbox-newer"
	sandbox.SourceJobID = "job-sandbox-newer"
	sandbox.SandboxID = "sandbox-1"
	sandbox.PredictionAsOf = decisionAt.Add(-5 * time.Minute)
	sandbox.CompletedAt = decisionAt.Add(-4 * time.Minute)
	sandbox.AvailableAt = decisionAt.Add(-3 * time.Minute)
	sandbox.Outcomes[0].Probability = 0.9
	sandbox.Outcomes[1].Probability = 0.1
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-ignore-sandbox",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{direct, sandbox},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{{
			PredictionModelID: "echo-producer-v7", ModelID: "echo",
			StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main",
		}},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 1 ||
		strategy.requests[0].Predictions[0].PredictionID != direct.PredictionID ||
		strategy.requests[0].Predictions[0].Outcomes[0].Probability != 0.7 ||
		len(result.Runs) != 1 || !result.Runs[0].EntrySubmissionEnabled {
		t.Fatalf("DIRECT-filtered result = %#v, requests = %#v", result, strategy.requests)
	}
}

func TestRunSandboxModeIgnoresNewerDirectResult(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	sandbox := validPrediction(decisionAt)
	sandbox.Model.Name = "gemini-3.6-flash"
	sandbox.SandboxID = "sandbox-1"
	direct := sandbox
	direct.Outcomes = append([]domain.PredictionOutcome(nil), sandbox.Outcomes...)
	direct.PredictionID = "pred-direct-newer"
	direct.SourceJobID = "job-direct-newer"
	direct.SandboxID = ""
	direct.PredictionAsOf = decisionAt.Add(-5 * time.Minute)
	direct.CompletedAt = decisionAt.Add(-4 * time.Minute)
	direct.AvailableAt = decisionAt.Add(-3 * time.Minute)
	direct.Outcomes[0].Probability = 0.85
	direct.Outcomes[1].Probability = 0.15
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-direct-newer",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{sandbox, direct},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{{
			PredictionModelID: "gemini-3.6-flash", ModelID: "gemini_masked",
			StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "wallet-2",
		}},
		PredictionSourceModes: map[string]domain.PredictionSourceMode{
			"gemini-3.6-flash": domain.PredictionSourceModeSandbox,
		},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 1 ||
		strategy.requests[0].Predictions[0].PredictionID != sandbox.PredictionID ||
		strategy.requests[0].Predictions[0].Outcomes[0].Probability != 0.7 ||
		len(result.Runs) != 1 || !result.Runs[0].EntrySubmissionEnabled {
		t.Fatalf("SANDBOX-filtered result = %#v, requests = %#v", result, strategy.requests)
	}
}

func TestRunDirectModeSandboxOnlyResultBlocksEntryForCoverage(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	sandbox := validPrediction(decisionAt)
	sandbox.Model.Name = "echo-producer-v7"
	sandbox.SandboxID = "sandbox-1"
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-sandbox-only",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{sandbox},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{{
			PredictionModelID: "echo-producer-v7", ModelID: "echo",
			StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main",
		}},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 0 ||
		len(result.Runs) != 1 || result.Runs[0].EntrySubmissionEnabled ||
		result.Runs[0].EntryBlockReason != domain.StrategyEntryBlockIncompleteModelCoverage {
		t.Fatalf("DIRECT coverage block = %#v, requests = %#v", result, strategy.requests)
	}
}

func TestSelectAvailablePredictionsRejectsMissingOrUnknownSourceMode(t *testing.T) {
	for _, test := range []struct {
		name  string
		modes map[string]domain.PredictionSourceMode
		want  string
	}{
		{name: "missing", modes: nil, want: `missing for configured model "producer-a"`},
		{
			name: "unknown", modes: map[string]domain.PredictionSourceMode{
				"producer-a": "BOTH",
			}, want: `configured model "producer-a" is unknown`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := resolvePredictionSourceModes([]domain.StrategyExecutionBinding{{PredictionModelID: "producer-a"}}, test.modes)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("resolvePredictionSourceModes() error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestRunRoutesCompletedResultsForDifferentModelsWithoutSyntheticPairs(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	current := validPrediction(decisionAt)
	current.Model.Name = "echo-producer-v7"
	oldUnmanifested := current
	oldUnmanifested.Outcomes = append([]domain.PredictionOutcome(nil), current.Outcomes...)
	oldUnmanifested.PredictionID = "pred-gemini-old-unmanifested"
	oldUnmanifested.SourceJobID = "job-gemini-old-unmanifested"
	oldUnmanifested.Model.Name = "gemini-3.6-flash"
	oldUnmanifested.SandboxID = "sandbox-gemini-old"
	oldUnmanifested.PredictionAsOf = decisionAt.Add(-2 * time.Hour)
	oldUnmanifested.Outcomes[0].Probability = 0.9
	oldUnmanifested.Outcomes[1].Probability = 0.1
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-missing-current-task",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{current, oldUnmanifested},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(current, 2, 2),
			},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{
			{PredictionModelID: "echo-producer-v7", ModelID: "echo", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main"},
			{PredictionModelID: "gemini-3.6-flash", ModelID: "gemini_masked", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-2"},
		},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(strategy.requests) != 2 || len(result.Runs) != 2 {
		t.Fatalf("requests/runs = %d/%d, want both exit-capable bindings", len(strategy.requests), len(result.Runs))
	}
	for _, request := range strategy.requests {
		switch request.Context.ModelID {
		case "echo":
			if len(request.Predictions) != 1 || request.Predictions[0].PredictionID != current.PredictionID {
				t.Fatalf("current manifest route = %#v, want only exact echo result", request.Predictions)
			}
		case "gemini_masked":
			if len(request.Predictions) != 1 || request.Predictions[0].PredictionID != oldUnmanifested.PredictionID {
				t.Fatalf("independent Gemini result route = %#v", request.Predictions)
			}
		default:
			t.Fatalf("unexpected strategy context %#v", request.Context)
		}
	}
	for _, run := range result.Runs {
		if !run.EntrySubmissionEnabled || run.EntryBlockReason != "" {
			t.Fatalf("binding run = %#v, want independent available-model entry state", run)
		}
	}
}

func TestRunUsesCompletedResultWhileNewerTaskIsPending(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	old := validPrediction(decisionAt)
	old.Model.Name = "echo-producer-v7"
	newTask := old
	newTask.PredictionID = "pred-current-pending"
	newTask.SourceJobID = "job-current-pending"
	newTask.PredictionAsOf = decisionAt.Add(-5 * time.Minute)
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-stale-mask",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{old},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(old, 1, 1),
				pendingPredictionExpectation(newTask, 2, 2),
			},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{{
			PredictionModelID: "echo-producer-v7", ModelID: "echo",
			StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main",
		}},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 1 ||
		strategy.requests[0].Predictions[0].PredictionID != old.PredictionID {
		t.Fatalf("completed result input = %#v", strategy.requests)
	}
	if len(result.Runs) != 1 || !result.Runs[0].EntrySubmissionEnabled || result.Runs[0].EntryBlockReason != "" {
		t.Fatalf("binding run = %#v, want available completed result", result.Runs)
	}
}

func TestRunRoutesIndependentCompletedGenerations(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	current := validPrediction(decisionAt)
	current.Model.Name = "echo-producer-v7"
	oldOther := current
	oldOther.PredictionID = "pred-gemini-old"
	oldOther.SourceJobID = "job-gemini-old"
	oldOther.Model.Name = "gemini-3.6-flash"
	oldOther.SandboxID = "sandbox-gemini-old"
	oldOther.PredictionAsOf = decisionAt.Add(-2 * time.Hour)
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-mixed-generation",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{current, oldOther},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(current, 2, 2),
				completedPredictionExpectation(oldOther, 1, 1),
			},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{
			{PredictionModelID: "echo-producer-v7", ModelID: "echo", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main"},
			{PredictionModelID: "gemini-3.6-flash", ModelID: "gemini_masked", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-2"},
		},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(strategy.requests) != 2 || len(result.Runs) != 2 {
		t.Fatalf("requests/runs = %d/%d, want both exit-capable bindings", len(strategy.requests), len(result.Runs))
	}
	for _, request := range strategy.requests {
		if len(request.Predictions) != 1 {
			t.Fatalf("independent result input = %#v, want one result per model", request.Predictions)
		}
	}
}

func TestRunCompletedTaskOlderThanPredictionLookbackCannotAuthorizeEntry(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	stale := validPrediction(decisionAt)
	stale.Model.Name = "echo-producer-v7"
	stale.SandboxID = "sandbox-stale"
	stale.PredictionAsOf = decisionAt.Add(-4 * time.Hour)
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-stale-completed",
			DecisionAt: decisionAt, Predictions: []domain.Prediction{stale},
			ExpectedPredictions: []domain.PredictionExpectation{completedPredictionExpectation(stale, 1, 1)},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		PredictionLookback: 3 * time.Hour, RequireCompleteModelCoverage: true,
		Bindings: []domain.StrategyExecutionBinding{{
			PredictionModelID: "echo-producer-v7", ModelID: "echo",
			StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main",
		}},
		Venue: "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 0 ||
		len(result.Runs) != 1 || result.Runs[0].EntrySubmissionEnabled {
		t.Fatalf("stale cycle result = %#v, requests = %#v", result, strategy.requests)
	}
}

// TestRunFailsClosedWhenInputCannotBeRecorded 验证 Run Fails Closed When Input Cannot Be Recorded 场景下的行为。
func TestRunFailsClosedWhenInputCannotBeRecorded(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	recorder := &fakeRecorder{inputError: errors.New("disk unavailable")}
	strategy := &fakeStrategy{}
	executor := &fakeExecutor{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-1",
			DecisionAt:    decisionAt,
			Predictions:   []domain.Prediction{prediction},
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     strategy,
		Recorder:                     recorder,
		Executor:                     executor,
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     []domain.StrategyExecutionBinding{testExecutionBinding()},
		Venue:                        "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := service.Run(context.Background(), decisionAt); err == nil {
		t.Fatal("Run() error = nil, want recorder failure")
	}
	if strategy.request.CycleID != "" || len(executor.intents) != 0 {
		t.Fatal("strategy or executor was called after recorder failure")
	}
}

// TestRunRejectsStrategyResponseThatOmitsAnOutcome 验证 Run Rejects Strategy Response That Omits An Outcome 场景下的行为。
func TestRunRejectsStrategyResponseThatOmitsAnOutcome(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	strategy := &fakeStrategy{response: domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		DecidedAt:     decisionAt.Add(time.Second),
		Evaluations: []domain.StrategyEvaluation{{
			DecisionID:   "pred-1:yes",
			PredictionID: prediction.PredictionID,
			MarketID:     prediction.MarketID,
			ConditionID:  prediction.ConditionID,
			OutcomeIndex: 0,
			TokenID:      prediction.Outcomes[0].TokenID,
			Action:       domain.StrategyActionSkip,
			ReasonCode:   "EDGE_TOO_LOW",
			Evidence:     domain.StrategyEvidence{Probability: 0.7},
		}},
	}}
	recorder := &fakeRecorder{}
	executor := &fakeExecutor{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-1",
			DecisionAt:    decisionAt,
			Predictions:   []domain.Prediction{prediction},
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     strategy,
		Recorder:                     recorder,
		Executor:                     executor,
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     []domain.StrategyExecutionBinding{testExecutionBinding()},
		Venue:                        "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := service.Run(context.Background(), decisionAt); !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("Run() error = %v, want ErrInvalidStrategy", err)
	}
	if recorder.outputRecorded || len(executor.intents) != 0 {
		t.Fatal("incomplete strategy response was recorded or executed")
	}
}

// TestRunRejectsStrategyResponseThatChangesExecutionAccount 验证 Run Rejects Strategy Response That Changes Execution Account 场景下的行为。
func TestRunRejectsStrategyResponseThatChangesExecutionAccount(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-empty",
			DecisionAt:    decisionAt,
			Predictions:   []domain.Prediction{},
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     contextHijackStrategy{},
		Recorder:                     &fakeRecorder{},
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     []domain.StrategyExecutionBinding{testExecutionBinding()},
		Venue:                        "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := service.Run(context.Background(), decisionAt); !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("Run() error = %v, want ErrInvalidStrategy", err)
	}
}

func TestRunRejectsFutureStrategyDecisionTime(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	strategy := &fakeStrategy{response: domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		DecidedAt:     decisionAt.Add(time.Hour),
		Evaluations:   []domain.StrategyEvaluation{},
		Exits:         []domain.StrategyExit{},
	}}
	recorder := &fakeRecorder{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-empty",
			DecisionAt:    decisionAt,
			Predictions:   []domain.Prediction{},
		}},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     strategy,
		Recorder:                     recorder,
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     []domain.StrategyExecutionBinding{testExecutionBinding()},
		Venue:                        "polymarket-paper",
		Now:                          func() time.Time { return decisionAt.Add(2 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := service.Run(context.Background(), decisionAt); !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("Run() error = %v, want ErrInvalidStrategy", err)
	}
	if recorder.outputRecorded {
		t.Fatal("future strategy response was recorded")
	}
}

// TestNewRejectsDuplicateAccountBinding 验证 New Rejects Duplicate Account Binding 场景下的行为。
func TestNewRejectsDuplicateAccountBinding(t *testing.T) {
	first := testExecutionBinding()
	second := first
	second.ModelID = "another-model"
	_, err := newTestService(Params{
		PredictionSource:             fakePredictionSource{},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     &fakeStrategy{},
		Recorder:                     &fakeRecorder{},
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     []domain.StrategyExecutionBinding{first, second},
		Venue:                        "polymarket-paper",
	})
	if err == nil {
		t.Fatal("New() error = nil, want duplicate execution account rejection")
	}
}

func TestNewRejectsSubmissionWithoutCompleteModelCoverage(t *testing.T) {
	_, err := newTestService(Params{
		PredictionSource: fakePredictionSource{},
		PositionSource:   fakePositionSource{},
		OrderBookSource:  &fakeOrderBookSource{},
		Strategy:         &fakeStrategy{},
		Recorder:         &fakeRecorder{},
		Executor:         &fakeExecutor{},
		SubmitEnabled:    true,
		Bindings:         []domain.StrategyExecutionBinding{testExecutionBinding()},
		Venue:            "polymarket-paper",
	})
	if err == nil || !strings.Contains(err.Error(), "complete prediction-model coverage") {
		t.Fatalf("New() error = %v", err)
	}
}

func TestNewRejectsInvalidPredictionSourceModes(t *testing.T) {
	for _, test := range []struct {
		name  string
		modes map[string]domain.PredictionSourceMode
		want  string
	}{
		{name: "missing", modes: nil, want: `missing for configured model "test"`},
		{
			name:  "unknown mode",
			modes: map[string]domain.PredictionSourceMode{"test": "BOTH"},
			want:  `configured model "test" is unknown`,
		},
		{
			name: "extra model",
			modes: map[string]domain.PredictionSourceMode{
				"test": domain.PredictionSourceModeDirect, "other": domain.PredictionSourceModeDirect,
			},
			want: `configured for unknown model "other"`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := New(Params{
				PredictionSource:      fakePredictionSource{},
				PositionSource:        fakePositionSource{},
				OrderBookSource:       &fakeOrderBookSource{},
				SnapshotRecorder:      &fakeOrderBookSnapshotRecorder{},
				Strategy:              &fakeStrategy{},
				Recorder:              &fakeRecorder{},
				Bindings:              []domain.StrategyExecutionBinding{testExecutionBinding()},
				PredictionSourceModes: test.modes,
				Venue:                 "polymarket-paper",
			})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("New() error = %v, want %q", err, test.want)
			}
		})
	}
}

func TestNewRejectsQuarantiningEveryBinding(t *testing.T) {
	binding := testExecutionBinding()
	_, err := newTestService(Params{
		PredictionSource:             fakePredictionSource{},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     &fakeStrategy{},
		Recorder:                     &fakeRecorder{},
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		SubmissionDisabledAccounts:   []string{binding.ExecutionAccountID},
		RequireCompleteModelCoverage: true,
		Bindings:                     []domain.StrategyExecutionBinding{binding},
		Venue:                        "polymarket-paper",
	})
	if err == nil || !strings.Contains(err.Error(), "cannot exclude every decision binding") {
		t.Fatalf("New() error = %v", err)
	}
}

// TestRunRejectsNonBoundaryTime 验证 Run Rejects Non Boundary Time 场景下的行为。
func TestRunRejectsNonBoundaryTime(t *testing.T) {
	service, err := newTestService(Params{
		PredictionSource:             fakePredictionSource{},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     &fakeStrategy{},
		Recorder:                     &fakeRecorder{},
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     []domain.StrategyExecutionBinding{testExecutionBinding()},
		Venue:                        "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := service.Run(context.Background(), time.Date(2026, 8, 18, 4, 21, 0, 0, time.UTC)); !errors.Is(err, ErrInvalidBoundary) {
		t.Fatalf("Run() error = %v, want ErrInvalidBoundary", err)
	}
}

func TestMultfactorV2EntryDoesNotRequireMidPriceHistory(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	request := domain.StrategyDecisionRequest{
		Context:              testBinding(),
		DecisionAt:           decisionAt,
		Predictions:          []domain.Prediction{prediction},
		ExecutionConstraints: domain.DefaultStrategyExecutionConstraints(),
		OrderBooks: []domain.OrderBookSnapshot{{
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID, OutcomeIndex: 0,
			TokenID: prediction.Outcomes[0].TokenID, Status: domain.OrderBookStatusOK,
			SourceAt: decisionAt, ObservedAt: decisionAt, DepthLimit: domain.StrategyOrderBookDepth,
			TickSize: "0.01",
			Bids:     []domain.PriceLevel{{Price: "0.48", Size: "10"}},
			Asks:     []domain.PriceLevel{{Price: "0.50", Size: "10"}},
		}},
	}
	evaluation := domain.StrategyEvaluation{
		DecisionID: "decision-1", PredictionID: prediction.PredictionID,
		MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
		OutcomeIndex: 0, TokenID: prediction.Outcomes[0].TokenID,
		Order: &domain.StrategyOrderParams{
			Side: domain.SideBuy, Type: domain.OrderTypeLimit, WorstPrice: "0.50", Size: "10", TimeInForce: domain.TimeInForceFOK,
		},
	}
	if _, err := buildEntryIntent(request, decisionAt.Add(time.Second), evaluation, "polymarket"); err != nil {
		t.Fatalf("buildEntryIntent() error = %v, want v2 to use strategy-owned price history", err)
	}
	if reason := inputFailureReason(request, prediction.Outcomes[0].TokenID); reason != "" {
		t.Fatalf("inputFailureReason() = %q, want no history-derived failure", reason)
	}
}

func TestMultfactorV2MissingHistoryDoesNotForceStaleData(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	books := make([]domain.OrderBookSnapshot, 0, len(prediction.Outcomes))
	evaluations := make([]domain.StrategyEvaluation, 0, len(prediction.Outcomes))
	for _, outcome := range prediction.Outcomes {
		books = append(books, domain.OrderBookSnapshot{
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
			OutcomeIndex: outcome.Index, TokenID: outcome.TokenID,
			Status: domain.OrderBookStatusOK, SourceAt: decisionAt, ObservedAt: decisionAt,
			DepthLimit: domain.StrategyOrderBookDepth, TickSize: "0.01", MinOrderSize: "1",
			Bids: []domain.PriceLevel{{Price: "0.48", Size: "10"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "10"}},
		})
		evaluations = append(evaluations, domain.StrategyEvaluation{
			DecisionID: fmt.Sprintf("decision-%d", outcome.Index), PredictionID: prediction.PredictionID,
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
			OutcomeIndex: outcome.Index, TokenID: outcome.TokenID,
			Action: domain.StrategyActionSkip, ReasonCode: domain.StrategyReasonEdgeTooLow,
			Evidence: domain.StrategyEvidence{Probability: outcome.Probability},
		})
	}
	request := domain.StrategyDecisionRequest{
		SchemaVersion: domain.StrategyInputSchemaVersion, CycleID: "cycle-no-history", InputID: "input-no-history",
		Context: testBinding(), DecisionAt: decisionAt, Predictions: []domain.Prediction{prediction}, OrderBooks: books,
		ExecutionConstraints: domain.DefaultStrategyExecutionConstraints(),
	}
	response := domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion, CycleID: request.CycleID, InputID: request.InputID,
		Context: request.Context, DecidedAt: decisionAt.Add(time.Second), Evaluations: evaluations, Exits: []domain.StrategyExit{},
	}
	if _, err := validateResponse(request, response, "polymarket"); err != nil {
		t.Fatalf("validateResponse() error = %v, want no history-derived STALE_DATA requirement", err)
	}
}

func TestMultfactorV1EntryDoesNotRequireMidPriceHistory(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	request := domain.StrategyDecisionRequest{
		Context: domain.StrategyExecutionContext{
			ModelID: "test", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "account-v1",
		},
		DecisionAt: decisionAt, Predictions: []domain.Prediction{prediction},
		ExecutionConstraints: domain.DefaultStrategyExecutionConstraints(),
		OrderBooks: []domain.OrderBookSnapshot{{
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID, OutcomeIndex: 0,
			TokenID: prediction.Outcomes[0].TokenID, Status: domain.OrderBookStatusOK,
			SourceAt: decisionAt, ObservedAt: decisionAt, DepthLimit: domain.StrategyOrderBookDepth,
			TickSize: "0.01",
			Bids:     []domain.PriceLevel{{Price: "0.48", Size: "10"}},
			Asks:     []domain.PriceLevel{{Price: "0.50", Size: "10"}},
		}},
	}
	evaluation := domain.StrategyEvaluation{
		DecisionID: "decision-v1", PredictionID: prediction.PredictionID,
		MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
		OutcomeIndex: 0, TokenID: prediction.Outcomes[0].TokenID,
		Order: &domain.StrategyOrderParams{
			Side: domain.SideBuy, Type: domain.OrderTypeLimit, WorstPrice: "0.50", Size: "10", TimeInForce: domain.TimeInForceFOK,
		},
	}
	if _, err := buildEntryIntent(request, decisionAt.Add(time.Second), evaluation, "polymarket"); err != nil {
		t.Fatalf("buildEntryIntent() error = %v, want v1 to ignore hourly history", err)
	}
	request.Context.StrategyID = "alpha_new"
	if _, err := buildEntryIntent(request, decisionAt.Add(time.Second), evaluation, "polymarket"); err != nil {
		t.Fatalf("buildEntryIntent() configured strategy error = %v", err)
	}
	if reason := inputFailureReason(request, prediction.Outcomes[0].TokenID); reason != "" {
		t.Fatalf("inputFailureReason() = %q, want no v1 history failure", reason)
	}
}

func TestV1OnlyCycleBuildsRequestWithoutMidPriceHistories(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-v1", DecisionAt: decisionAt,
			Predictions: []domain.Prediction{prediction},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		Bindings: []domain.StrategyExecutionBinding{{
			ModelID: "test", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "account-v1",
		}},
		Venue: "polymarket", Now: func() time.Time { return decisionAt.Add(time.Second) },
	})
	if err != nil {
		t.Fatal(err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(strategy.requests) != 1 || len(result.Runs) != 1 {
		t.Fatalf("strategy requests=%d runs=%d", len(strategy.requests), len(result.Runs))
	}
}

func TestMixedCycleCallsV1AndV2WithoutMidPriceHistoryDependency(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion,
			SnapshotID:    "predsnap-mixed", DecisionAt: decisionAt,
			Predictions: []domain.Prediction{prediction},
		}},
		PositionSource: fakePositionSource{}, OrderBookSource: &fakeOrderBookSource{},
		Strategy: strategy, Recorder: &fakeRecorder{},
		Bindings: []domain.StrategyExecutionBinding{
			{ModelID: "test", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "account-v1"},
			{ModelID: "test", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "account-v2"},
		},
		Venue: "polymarket", Now: func() time.Time { return decisionAt.Add(time.Second) },
	})
	if err != nil {
		t.Fatal(err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(strategy.requests) != 2 || len(result.Runs) != 2 ||
		strategy.requests[0].Context.StrategyID != domain.StrategyIDMultfactorV1 ||
		strategy.requests[1].Context.StrategyID != domain.StrategyIDMultfactorV2 ||
		result.Runs[0].Error != nil || result.Runs[1].Error != nil {
		t.Fatalf("mixed result=%#v strategy requests=%#v", result, strategy.requests)
	}
}

func TestUnsafeStrategyIDFailsClosedBeforeStrategyOutputCanCreateAnIntent(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	request := domain.StrategyDecisionRequest{
		SchemaVersion: domain.StrategyInputSchemaVersion,
		CycleID:       "cycle-unknown",
		InputID:       "input-unknown",
		Context: domain.StrategyExecutionContext{
			ModelID: "test", StrategyID: "strategy v3", ExecutionAccountID: "account-1",
		},
		DecisionAt: decisionAt,
	}
	response := domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		CycleID:       request.CycleID,
		InputID:       request.InputID,
		Context:       request.Context,
		DecidedAt:     decisionAt.Add(time.Second),
		Evaluations:   []domain.StrategyEvaluation{},
		Exits:         []domain.StrategyExit{},
	}
	if _, err := validateResponse(request, response, "polymarket"); err == nil || !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("validateResponse() error = %v, want unsupported strategy rejection", err)
	}
}

func TestConfiguredStrategyResponseContextCannotClaimAnotherRoute(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	request := domain.StrategyDecisionRequest{
		SchemaVersion: domain.StrategyInputSchemaVersion,
		CycleID:       "cycle-alpha",
		InputID:       "input-alpha",
		Context: domain.StrategyExecutionContext{
			ModelID: "deepseek_masked", StrategyID: "alpha_new", ExecutionAccountID: "main",
		},
		DecisionAt: decisionAt,
	}
	response := domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		CycleID:       request.CycleID,
		InputID:       request.InputID,
		Context: domain.StrategyExecutionContext{
			ModelID: "deepseek_masked", StrategyID: "beta_new", ExecutionAccountID: "wallet-1",
		},
		DecidedAt: decisionAt.Add(time.Second),
	}
	if _, err := validateResponse(request, response, "polymarket"); err == nil || !errors.Is(err, ErrInvalidStrategy) {
		t.Fatalf("validateResponse() error = %v, want exact configured-route context rejection", err)
	}
}

func TestStrategySpecificEvidenceMetricsAndUniverseReason(t *testing.T) {
	request := domain.StrategyDecisionRequest{Context: domain.StrategyExecutionContext{
		ModelID: "test", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "account-v1",
	}, OrderBooks: []domain.OrderBookSnapshot{{
		TokenID: "token", Status: domain.OrderBookStatusOK,
		Asks: []domain.PriceLevel{{Price: "0.50", Size: "10"}},
	}}}
	evidence := domain.StrategyEvidence{Metrics: map[string]string{
		"best_ask": "0.50", "near_logdiff_usd": "2.40", "rel_spread": "0.05",
	}}
	if err := validateEvidenceMetrics(evidence, request, "token", true); err != nil {
		t.Fatalf("v1 evidence error = %v", err)
	}
	evidence.Metrics["MOM"] = "-0.01"
	evidence.Metrics["best_bid"] = "0.49"
	evidence.Metrics["expected_avg_price"] = "0.501"
	evidence.Metrics["target_shares"] = "19.96007984031936"
	evidence.Metrics["depth_capped"] = "1"
	if err := validateEvidenceMetrics(evidence, request, "token", true); err != nil {
		t.Fatalf("optional Python audit metrics error = %v", err)
	}
	evidence.Metrics[" "] = "1"
	if err := validateEvidenceMetrics(evidence, request, "token", true); err == nil ||
		!strings.Contains(err.Error(), "key must be non-empty") {
		t.Fatalf("blank metrics key error = %v", err)
	}
	delete(evidence.Metrics, " ")
	evidence.Metrics["expected_avg_price"] = "not-a-decimal"
	if err := validateEvidenceMetrics(evidence, request, "token", true); err == nil ||
		!strings.Contains(err.Error(), "must be a decimal string") {
		t.Fatalf("invalid metrics value error = %v", err)
	}
	if !validSkipReason(domain.StrategyReasonOutsideUniverse) {
		t.Fatal("OUTSIDE_STRATEGY_UNIVERSE is not accepted as an auditable SKIP reason")
	}
}

func TestConfiguredStrategyOnlyNeedsBestAskMetric(t *testing.T) {
	book := []domain.OrderBookSnapshot{{
		TokenID: "token", Status: domain.OrderBookStatusOK,
		Asks: []domain.PriceLevel{{Price: "0.50", Size: "10"}},
	}}
	request := func(strategyID string) domain.StrategyDecisionRequest {
		return domain.StrategyDecisionRequest{Context: domain.StrategyExecutionContext{
			ModelID: "test", StrategyID: strategyID, ExecutionAccountID: "account-x",
		}, OrderBooks: book}
	}
	bestAskOnly := domain.StrategyEvidence{Metrics: map[string]string{"best_ask": "0.50", "mid_edge": "0.12"}}
	if err := validateEvidenceMetrics(bestAskOnly, request("brier_mid_edge_once"), "token", true); err != nil {
		t.Fatalf("configured strategy with best_ask only error = %v", err)
	}
	for _, strategyID := range []string{domain.StrategyIDMultfactorV1, domain.StrategyIDMultfactorV2} {
		if err := validateEvidenceMetrics(bestAskOnly, request(strategyID), "token", true); err == nil ||
			!strings.Contains(err.Error(), "near_logdiff_usd") {
			t.Fatalf("%s without factor metrics error = %v, want rejection", strategyID, err)
		}
	}
	wrongAsk := domain.StrategyEvidence{Metrics: map[string]string{"best_ask": "0.51"}}
	if err := validateEvidenceMetrics(wrongAsk, request("brier_mid_edge_once"), "token", true); err == nil ||
		!strings.Contains(err.Error(), "must equal the input best ask") {
		t.Fatalf("configured strategy with wrong best_ask error = %v", err)
	}
	missingAsk := domain.StrategyEvidence{Metrics: map[string]string{"mid_edge": "0.12"}}
	if err := validateEvidenceMetrics(missingAsk, request("brier_mid_edge_once"), "token", true); err == nil ||
		!strings.Contains(err.Error(), "best_ask") {
		t.Fatalf("configured strategy without best_ask error = %v", err)
	}
}

func TestDecisionIntentCompletionRequiresDurableExecutionOwnership(t *testing.T) {
	if _, complete := decisionIntentCompletion(port.OrderSubmitResult{}, errors.New("database unavailable")); complete {
		t.Fatal("delivery without a durable execution order was marked terminal")
	}
	cases := []struct {
		status domain.OrderStatus
		want   domain.DecisionIntentDeliveryStatus
	}{
		{status: domain.OrderStatusRejected, want: domain.DecisionIntentFailed},
		{status: domain.OrderStatusUnknown, want: domain.DecisionIntentUnknown},
		{status: domain.OrderStatusManualReview, want: domain.DecisionIntentUnknown},
		{status: domain.OrderStatusAcknowledged, want: domain.DecisionIntentSubmitted},
		{status: domain.OrderStatusFilled, want: domain.DecisionIntentSubmitted},
	}
	for _, testCase := range cases {
		completion, complete := decisionIntentCompletion(port.OrderSubmitResult{Order: domain.Order{
			ID: "order-1", Status: testCase.status,
		}}, errors.New("execution returned an audited result"))
		if !complete || completion.Status != testCase.want || completion.OrderID != "order-1" || completion.LastError == "" {
			t.Fatalf("status %s completion = %#v, complete=%v", testCase.status, completion, complete)
		}
	}
}

func TestDeliverPendingSurfacesReplayedRejectedAndUnknownOrders(t *testing.T) {
	for _, status := range []domain.OrderStatus{domain.OrderStatusRejected, domain.OrderStatusUnknown} {
		t.Run(string(status), func(t *testing.T) {
			intent := domain.OrderIntent{ClientOrderID: "client-1", ExecutionAccountID: "account-active"}
			recorder := &fakeRecorder{deliveries: []domain.DecisionIntentDelivery{{
				CycleID: "cycle-1", ClientOrderID: intent.ClientOrderID,
				Intent: intent, Status: domain.DecisionIntentPending,
			}}}
			service := &Service{recorder: recorder, executor: fixedResultExecutor{result: port.OrderSubmitResult{
				Order: domain.Order{ID: "order-1", Status: status},
			}}, activeExecutionAccountIDs: []string{"account-active"}, entryEnabledExecutionAccountIDs: []string{"account-active"}}
			results, err := service.deliverPending(context.Background(), "cycle-1")
			if err == nil || len(results) != 1 || results[0].Error == nil {
				t.Fatalf("deliverPending() results=%#v error=%v", results, err)
			}
			want := domain.DecisionIntentFailed
			if status == domain.OrderStatusUnknown {
				want = domain.DecisionIntentUnknown
			}
			if results[0].DeliveryStatus != want || recorder.deliveries[0].Status != want {
				t.Fatalf("delivery status=%s stored=%s want=%s", results[0].DeliveryStatus, recorder.deliveries[0].Status, want)
			}
		})
	}
}

func TestDeliverPendingOnlyForgivesUnknownAwaitingFillEvidence(t *testing.T) {
	for _, test := range []struct {
		name      string
		status    domain.OrderStatus
		code      string
		submitErr error
		want      bool
		stored    domain.DecisionIntentDeliveryStatus
	}{
		{name: "fill evidence pending", status: domain.OrderStatusUnknown, code: "VENUE_FILL_EVIDENCE_PENDING", want: true, stored: domain.DecisionIntentUnknown},
		{name: "fill details unavailable", status: domain.OrderStatusUnknown, code: "CLOB_FILL_DETAILS_UNAVAILABLE", want: true, stored: domain.DecisionIntentUnknown},
		{name: "venue server error", status: domain.OrderStatusUnknown, code: "CLOB_SERVER_ERROR", stored: domain.DecisionIntentUnknown},
		{name: "incomplete submit", status: domain.OrderStatusUnknown, code: "INCOMPLETE_SUBMIT_ATTEMPT", stored: domain.DecisionIntentUnknown},
		{name: "order not found", status: domain.OrderStatusUnknown, code: "CLOB_ORDER_NOT_FOUND", stored: domain.DecisionIntentUnknown},
		{name: "no reason", status: domain.OrderStatusUnknown, stored: domain.DecisionIntentUnknown},
		{name: "pending code with submit error", status: domain.OrderStatusUnknown, code: "VENUE_FILL_EVIDENCE_PENDING", submitErr: errors.New("retain reservation failed"), stored: domain.DecisionIntentUnknown},
		{name: "manual review keeps failing", status: domain.OrderStatusManualReview, code: "VENUE_FILL_EVIDENCE_PENDING", stored: domain.DecisionIntentUnknown},
	} {
		t.Run(test.name, func(t *testing.T) {
			intent := domain.OrderIntent{ClientOrderID: "client-1", ExecutionAccountID: "account-active"}
			recorder := &fakeRecorder{deliveries: []domain.DecisionIntentDelivery{{
				CycleID: "cycle-1", ClientOrderID: intent.ClientOrderID,
				Intent: intent, Status: domain.DecisionIntentPending,
			}}}
			service := &Service{recorder: recorder, executor: fixedResultExecutor{
				result: port.OrderSubmitResult{Order: domain.Order{ID: "order-1", Status: test.status, FailureCode: test.code}},
				err:    test.submitErr,
			}, activeExecutionAccountIDs: []string{"account-active"}, entryEnabledExecutionAccountIDs: []string{"account-active"}}
			results, err := service.deliverPending(context.Background(), "cycle-1")
			if len(results) != 1 || recorder.deliveries[0].Status != test.stored {
				t.Fatalf("results=%#v stored=%s", results, recorder.deliveries[0].Status)
			}
			if results[0].AwaitingFillEvidence != test.want || (err == nil) != test.want || (results[0].Error == nil) != test.want {
				t.Fatalf("awaiting=%v result error=%v deliver error=%v, want forgiven=%v", results[0].AwaitingFillEvidence, results[0].Error, err, test.want)
			}
		})
	}
}

func TestDeliverPendingLeavesMissingOrderOwnershipLeasedAndUnhealthy(t *testing.T) {
	intent := domain.OrderIntent{ClientOrderID: "client-1", ExecutionAccountID: "account-active"}
	recorder := &fakeRecorder{deliveries: []domain.DecisionIntentDelivery{{
		CycleID: "cycle-1", ClientOrderID: intent.ClientOrderID,
		Intent: intent, Status: domain.DecisionIntentPending,
	}}}
	service := &Service{recorder: recorder, executor: fixedResultExecutor{}, activeExecutionAccountIDs: []string{"account-active"}, entryEnabledExecutionAccountIDs: []string{"account-active"}}
	results, err := service.deliverPending(context.Background(), "cycle-1")
	if err == nil || len(results) != 1 || results[0].Error == nil ||
		recorder.deliveries[0].Status != domain.DecisionIntentSubmitting {
		t.Fatalf("deliverPending() results=%#v stored=%#v error=%v", results, recorder.deliveries, err)
	}
}

func TestRecoverStartupDefersFrozenDeliveryWhileVenueRouteIsMaintenanceOnly(t *testing.T) {
	intent := domain.OrderIntent{
		ClientOrderID: "client-maintenance", ExecutionAccountID: "account-active",
		Venue: "kalshi", MarketSource: domain.MarketSourceKalshi,
	}
	recorder := &fakeRecorder{deliveries: []domain.DecisionIntentDelivery{{
		CycleID: "old-cycle", ClientOrderID: intent.ClientOrderID,
		Intent: intent, Status: domain.DecisionIntentSubmitting, Attempt: 1,
	}}}
	executor := &fakeExecutor{}
	service := &Service{
		recorder: recorder, executor: executor, submissionPolicy: fixedSubmissionPolicy(false), submitEnabled: true,
		activeExecutionAccountIDs:       []string{"account-active"},
		entryEnabledExecutionAccountIDs: []string{"account-active"},
		now:                             func() time.Time { return time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC) },
	}
	if err := service.RecoverStartup(context.Background()); err != nil {
		t.Fatalf("RecoverStartup() maintenance deferral error = %v", err)
	}
	if len(executor.intents) != 0 || recorder.deliveries[0].Status != domain.DecisionIntentSubmitting {
		t.Fatalf("maintenance recovery submitted or completed frozen delivery: executor=%#v delivery=%#v", executor.intents, recorder.deliveries[0])
	}
}

func TestRecoverStartupDrainsMoreThanOneClaimBatchBeforeNewSchedule(t *testing.T) {
	deliveries := make([]domain.DecisionIntentDelivery, 201)
	for index := range deliveries {
		deliveries[index] = domain.DecisionIntentDelivery{
			CycleID:       "old-cycle",
			ClientOrderID: fmt.Sprintf("client-%03d", index),
			Intent: domain.OrderIntent{
				ClientOrderID: fmt.Sprintf("client-%03d", index), ExecutionAccountID: "account-active",
			},
			Status:  domain.DecisionIntentSubmitting,
			Attempt: 1,
		}
	}
	recorder := &fakeRecorder{deliveries: deliveries}
	executor := &fakeExecutor{}
	service := &Service{
		recorder: recorder, executor: executor, submitEnabled: true,
		activeExecutionAccountIDs:       []string{"account-active"},
		entryEnabledExecutionAccountIDs: []string{"account-active"},
		now:                             func() time.Time { return time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC) },
	}
	if err := service.RecoverStartup(context.Background()); err != nil {
		t.Fatalf("RecoverStartup() error = %v", err)
	}
	if recorder.requeueCalls != 3 || len(executor.intents) != 201 {
		t.Fatalf("requeue calls=%d submitted=%d", recorder.requeueCalls, len(executor.intents))
	}
	for _, delivery := range recorder.deliveries {
		if delivery.Status != domain.DecisionIntentSubmitted {
			t.Fatalf("delivery %q status = %s", delivery.ClientOrderID, delivery.Status)
		}
	}
}

func TestRecoverStartupLeavesRetiredDeliveriesUntouched(t *testing.T) {
	recorder := &fakeRecorder{deliveries: []domain.DecisionIntentDelivery{
		{
			CycleID: "old-active", ClientOrderID: "active-submitting",
			Intent: domain.OrderIntent{ClientOrderID: "active-submitting", ExecutionAccountID: "account-active"},
			Status: domain.DecisionIntentSubmitting, Attempt: 1,
		},
		{
			CycleID: "old-retired", ClientOrderID: "retired-submitting",
			Intent: domain.OrderIntent{ClientOrderID: "retired-submitting", ExecutionAccountID: "account-retired"},
			Status: domain.DecisionIntentSubmitting, Attempt: 1,
		},
		{
			CycleID: "old-retired", ClientOrderID: "retired-pending",
			Intent: domain.OrderIntent{ClientOrderID: "retired-pending", ExecutionAccountID: "account-retired"},
			Status: domain.DecisionIntentPending,
		},
	}}
	executor := &fakeExecutor{}
	service := &Service{
		recorder: recorder, executor: executor, submitEnabled: true,
		activeExecutionAccountIDs:       []string{"account-active"},
		entryEnabledExecutionAccountIDs: []string{"account-active"},
		now:                             func() time.Time { return time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC) },
	}
	if err := service.RecoverStartup(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(executor.intents) != 1 || executor.intents[0].ExecutionAccountID != "account-active" {
		t.Fatalf("submitted intents = %#v", executor.intents)
	}
	if recorder.deliveries[0].Status != domain.DecisionIntentSubmitted ||
		recorder.deliveries[1].Status != domain.DecisionIntentSubmitting ||
		recorder.deliveries[2].Status != domain.DecisionIntentPending {
		t.Fatalf("delivery statuses = %s/%s/%s", recorder.deliveries[0].Status, recorder.deliveries[1].Status, recorder.deliveries[2].Status)
	}
	for _, accounts := range append(recorder.requeueAccountCalls, recorder.claimAccountCalls...) {
		if len(accounts) != 1 || accounts[0] != "account-active" {
			t.Fatalf("recovery allowlist = %#v", accounts)
		}
	}
}

func TestRecoverStartupFailsClosedForUnresolvedQuarantinedDelivery(t *testing.T) {
	recorder := &fakeRecorder{deliveries: []domain.DecisionIntentDelivery{
		{
			CycleID: "old-active", ClientOrderID: "active-pending",
			Intent: domain.OrderIntent{ClientOrderID: "active-pending", ExecutionAccountID: "account-active"},
			Status: domain.DecisionIntentPending,
		},
		{
			CycleID: "old-quarantined", ClientOrderID: "quarantined-pending",
			Intent: domain.OrderIntent{ClientOrderID: "quarantined-pending", ExecutionAccountID: "account-quarantined"},
			Status: domain.DecisionIntentPending,
		},
	}}
	executor := &fakeExecutor{}
	service := &Service{
		recorder: recorder, executor: executor, submitEnabled: true,
		activeExecutionAccountIDs:    []string{"account-active"},
		submissionDisabledAccounts:   []string{"account-quarantined"},
		submissionDisabledAccountSet: map[string]struct{}{"account-quarantined": {}},
		now:                          func() time.Time { return time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC) },
	}
	err := service.RecoverStartup(context.Background())
	if err == nil || !strings.Contains(err.Error(), "unresolved intent") {
		t.Fatalf("RecoverStartup() error = %v, want quarantined intent rejection", err)
	}
	if len(executor.intents) != 0 || recorder.requeueCalls != 0 ||
		recorder.deliveries[0].Status != domain.DecisionIntentPending ||
		recorder.deliveries[1].Status != domain.DecisionIntentPending {
		t.Fatalf("fail-closed recovery mutated or submitted work: executor=%#v recorder=%#v", executor.intents, recorder)
	}
}

func TestSellOnlyRecoveryNeverClaimsOrRequeuesBuy(t *testing.T) {
	recorder := &fakeRecorder{deliveries: []domain.DecisionIntentDelivery{
		{
			CycleID: "old-cycle", ClientOrderID: "old-buy-submitting",
			Intent: domain.OrderIntent{ClientOrderID: "old-buy-submitting", ExecutionAccountID: "account-active", Side: domain.SideBuy},
			Status: domain.DecisionIntentSubmitting, Attempt: 1,
		},
		{
			CycleID: "old-cycle", ClientOrderID: "old-buy-pending",
			Intent: domain.OrderIntent{ClientOrderID: "old-buy-pending", ExecutionAccountID: "account-active", Side: domain.SideBuy},
			Status: domain.DecisionIntentPending,
		},
		{
			CycleID: "old-cycle", ClientOrderID: "old-sell-submitting",
			Intent: domain.OrderIntent{ClientOrderID: "old-sell-submitting", ExecutionAccountID: "account-active", Side: domain.SideSell},
			Status: domain.DecisionIntentSubmitting, Attempt: 1,
		},
	}}
	executor := &fakeExecutor{}
	service := &Service{
		recorder: recorder, executor: executor, submitEnabled: true, entrySubmissionDisabled: true,
		activeExecutionAccountIDs: []string{"account-active"},
		now:                       func() time.Time { return time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC) },
	}

	if err := service.RecoverStartup(context.Background()); err != nil {
		t.Fatalf("RecoverStartup() error = %v", err)
	}
	if len(executor.intents) != 1 || executor.intents[0].Side != domain.SideSell {
		t.Fatalf("submitted intents = %#v, want exactly one SELL", executor.intents)
	}
	if recorder.deliveries[0].Status != domain.DecisionIntentSubmitting ||
		recorder.deliveries[1].Status != domain.DecisionIntentPending ||
		recorder.deliveries[2].Status != domain.DecisionIntentSubmitted {
		t.Fatalf("stored delivery statuses = %s/%s/%s", recorder.deliveries[0].Status, recorder.deliveries[1].Status, recorder.deliveries[2].Status)
	}
}

func TestAccountEntryGateRecoveryClaimsMainWallet1OnlyForSellAndWallet67ForBothSides(t *testing.T) {
	deliveries := []domain.DecisionIntentDelivery{
		{CycleID: "old", ClientOrderID: "main-buy-submitting", Intent: domain.OrderIntent{ClientOrderID: "main-buy-submitting", ExecutionAccountID: "main", Side: domain.SideBuy}, Status: domain.DecisionIntentSubmitting, Attempt: 1},
		{CycleID: "old", ClientOrderID: "wallet1-buy-pending", Intent: domain.OrderIntent{ClientOrderID: "wallet1-buy-pending", ExecutionAccountID: "wallet-1", Side: domain.SideBuy}, Status: domain.DecisionIntentPending},
		{CycleID: "old", ClientOrderID: "main-sell-submitting", Intent: domain.OrderIntent{ClientOrderID: "main-sell-submitting", ExecutionAccountID: "main", Side: domain.SideSell}, Status: domain.DecisionIntentSubmitting, Attempt: 1},
		{CycleID: "old", ClientOrderID: "wallet6-buy-submitting", Intent: domain.OrderIntent{ClientOrderID: "wallet6-buy-submitting", ExecutionAccountID: "wallet-6", Side: domain.SideBuy}, Status: domain.DecisionIntentSubmitting, Attempt: 1},
		{CycleID: "old", ClientOrderID: "wallet7-sell-pending", Intent: domain.OrderIntent{ClientOrderID: "wallet7-sell-pending", ExecutionAccountID: "wallet-7", Side: domain.SideSell}, Status: domain.DecisionIntentPending},
	}
	recorder := &fakeRecorder{deliveries: deliveries}
	executor := &fakeExecutor{}
	service := &Service{
		recorder: recorder, executor: executor, submitEnabled: true,
		activeExecutionAccountIDs:        []string{"main", "wallet-1", "wallet-6", "wallet-7"},
		entryEnabledExecutionAccountIDs:  []string{"wallet-6", "wallet-7"},
		entryDisabledExecutionAccountIDs: []string{"main", "wallet-1"},
		now:                              func() time.Time { return time.Date(2026, 8, 20, 0, 0, 0, 0, time.UTC) },
	}
	if err := service.RecoverStartup(context.Background()); err != nil {
		t.Fatalf("RecoverStartup() error=%v", err)
	}
	if len(recorder.requeueAccountCalls) != 2 || len(recorder.claimAccountCalls) != 4 ||
		!reflect.DeepEqual(recorder.requeueAccountCalls[0], []string{"wallet-6", "wallet-7"}) || recorder.requeueSideCalls[0] != "" ||
		!reflect.DeepEqual(recorder.requeueAccountCalls[1], []string{"main", "wallet-1"}) || recorder.requeueSideCalls[1] != domain.SideSell ||
		!reflect.DeepEqual(recorder.claimAccountCalls[0], []string{"wallet-6"}) || recorder.claimSideCalls[0] != "" ||
		!reflect.DeepEqual(recorder.claimAccountCalls[1], []string{"wallet-7"}) || recorder.claimSideCalls[1] != "" ||
		!reflect.DeepEqual(recorder.claimAccountCalls[2], []string{"main"}) || recorder.claimSideCalls[2] != domain.SideSell ||
		!reflect.DeepEqual(recorder.claimAccountCalls[3], []string{"wallet-1"}) || recorder.claimSideCalls[3] != domain.SideSell {
		t.Fatalf("recovery cohorts accounts=%#v/%#v sides=%#v/%#v", recorder.requeueAccountCalls, recorder.claimAccountCalls, recorder.requeueSideCalls, recorder.claimSideCalls)
	}
	if len(executor.intents) != 3 {
		t.Fatalf("submitted intents=%#v, want wallet6 BUY, wallet7 SELL, main SELL", executor.intents)
	}
	if recorder.deliveries[0].Status != domain.DecisionIntentSubmitting || recorder.deliveries[1].Status != domain.DecisionIntentPending {
		t.Fatalf("blocked BUY deliveries changed: %#v/%#v", recorder.deliveries[0], recorder.deliveries[1])
	}
	for _, index := range []int{2, 3, 4} {
		if recorder.deliveries[index].Status != domain.DecisionIntentSubmitted {
			t.Fatalf("allowed delivery %d status=%s", index, recorder.deliveries[index].Status)
		}
	}
}

// TestValidateResponseBuildsLotAddressedFOKExit 验证 Validate Response Builds Lot Addressed FOK Exit 场景下的行为。
func TestValidateResponseBuildsLotAddressedFOKExit(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	request := domain.StrategyDecisionRequest{
		SchemaVersion: domain.StrategyInputSchemaVersion, CycleID: "cycle-1", InputID: "input-1",
		Context: testBinding(), DecisionAt: decisionAt,
		Positions: []domain.StrategyPositionLot{{
			LotID: "lot-1", MarketID: "market-1", ConditionID: "condition-1",
			OutcomeIndex: 0, OutcomeName: "Yes", TokenID: "yes-token", NegRisk: true,
			EnteredAt: decisionAt.Add(-49 * time.Hour), Shares: "12.50", EntryPrice: "0.40",
		}},
		OrderBooks: []domain.OrderBookSnapshot{{
			MarketID: "market-1", ConditionID: "condition-1", OutcomeIndex: 0, TokenID: "yes-token",
			Status: domain.OrderBookStatusOK, SourceAt: decisionAt, ObservedAt: decisionAt,
			DepthLimit: domain.StrategyOrderBookDepth, TickSize: "0.01", MinOrderSize: "1",
			Bids: []domain.PriceLevel{{Price: "0.49", Size: "20"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
		}},
		ExecutionConstraints: domain.DefaultStrategyExecutionConstraints(),
	}
	response := domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion, CycleID: request.CycleID, InputID: request.InputID,
		Context: request.Context, DecidedAt: decisionAt.Add(time.Second), Evaluations: []domain.StrategyEvaluation{},
		Exits: []domain.StrategyExit{{
			DecisionID: "exit-1", LotID: "lot-1", TokenID: "yes-token", ReasonCode: domain.StrategyReasonHold48H,
			Order: &domain.StrategyOrderParams{
				Side: domain.SideSell, Type: domain.OrderTypeLimit, WorstPrice: "0.49", Size: "12.50", TimeInForce: domain.TimeInForceFOK,
			},
		}},
	}
	intents, err := validateResponse(request, response, "polymarket")
	if err != nil {
		t.Fatalf("validateResponse() error = %v", err)
	}
	if len(intents) != 1 || intents[0].Side != domain.SideSell || intents[0].TargetLotID != "lot-1" ||
		intents[0].ExpectedNegRisk == nil || !*intents[0].ExpectedNegRisk || intents[0].TimeInForce != domain.TimeInForceFOK {
		t.Fatalf("exit intents = %#v", intents)
	}
}

func TestValidateResponseBuildsKalshiIOCExit(t *testing.T) {
	decisionAt := time.Date(2026, 9, 1, 4, 20, 0, 0, time.UTC)
	request := domain.StrategyDecisionRequest{
		SchemaVersion: domain.StrategyInputSchemaVersion, CycleID: "cycle-kalshi-exit", InputID: "input-kalshi-exit",
		Context: testBinding(), DecisionAt: decisionAt,
		Positions: []domain.StrategyPositionLot{{
			LotID: "lot-kalshi", MarketSource: domain.MarketSourceKalshi, MarketID: "KXTEST",
			ConditionID: "kalshi:KXTEST", OutcomeIndex: 0, OutcomeName: "Yes",
			TokenID: "kalshi:KXTEST:YES", EnteredAt: decisionAt.Add(-49 * time.Hour), Shares: "12", EntryPrice: "0.40",
		}},
		OrderBooks: []domain.OrderBookSnapshot{{
			MarketSource: domain.MarketSourceKalshi, MarketID: "KXTEST", ConditionID: "kalshi:KXTEST",
			OutcomeIndex: 0, OutcomeID: "YES", TokenID: "kalshi:KXTEST:YES", Status: domain.OrderBookStatusOK,
			SourceAt: decisionAt, ObservedAt: decisionAt, DepthLimit: domain.StrategyOrderBookDepth,
			TickSize: "0.01", MinOrderSize: "1", Bids: []domain.PriceLevel{{Price: "0.49", Size: "5"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
		}},
		ExecutionConstraints: domain.DefaultStrategyExecutionConstraints(),
	}
	response := domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion, CycleID: request.CycleID, InputID: request.InputID,
		Context: request.Context, DecidedAt: decisionAt.Add(time.Second), Evaluations: []domain.StrategyEvaluation{},
		Exits: []domain.StrategyExit{{
			DecisionID: "exit-kalshi", LotID: "lot-kalshi", TokenID: "kalshi:KXTEST:YES", ReasonCode: domain.StrategyReasonHold48H,
			Order: &domain.StrategyOrderParams{
				Side: domain.SideSell, Type: domain.OrderTypeLimit, WorstPrice: "0.49", Size: "12", TimeInForce: domain.TimeInForceFOK,
			},
		}},
	}
	intents, err := validateResponse(request, response, "polymarket")
	if err != nil {
		t.Fatalf("validateResponse() error = %v", err)
	}
	if len(intents) != 1 || intents[0].Venue != "kalshi" || intents[0].TimeInForce != domain.TimeInForceIOC ||
		intents[0].Metadata["strategy_time_in_force"] != "FOK" || intents[0].Metadata["execution_time_in_force"] != "IOC" {
		t.Fatalf("Kalshi exit intent = %#v", intents)
	}
}

func TestCoverageEntryGateBlocksMalformedBuyButPreservesValidExit(t *testing.T) {
	decisionAt := time.Date(2026, 8, 18, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	request := domain.StrategyDecisionRequest{
		SchemaVersion: domain.StrategyInputSchemaVersion, CycleID: "cycle-coverage", InputID: "input-coverage",
		Context: domain.StrategyExecutionContext{
			ModelID: "test", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "account-test-v1",
		},
		DecisionAt: decisionAt, Predictions: []domain.Prediction{prediction},
		Positions: []domain.StrategyPositionLot{{
			LotID: "lot-1", MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
			OutcomeIndex: 0, OutcomeName: "Yes", TokenID: prediction.Outcomes[0].TokenID,
			EnteredAt: decisionAt.Add(-49 * time.Hour), Shares: "12.50", EntryPrice: "0.40",
		}},
		OrderBooks: []domain.OrderBookSnapshot{
			{
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID, OutcomeIndex: 0,
				TokenID: prediction.Outcomes[0].TokenID, Status: domain.OrderBookStatusOK,
				SourceAt: decisionAt, ObservedAt: decisionAt, DepthLimit: domain.StrategyOrderBookDepth,
				TickSize: "0.01", MinOrderSize: "1", Bids: []domain.PriceLevel{{Price: "0.49", Size: "20"}},
				Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
			},
			{
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID, OutcomeIndex: 1,
				TokenID: prediction.Outcomes[1].TokenID, Status: domain.OrderBookStatusOK,
				SourceAt: decisionAt, ObservedAt: decisionAt, DepthLimit: domain.StrategyOrderBookDepth,
				TickSize: "0.01", MinOrderSize: "1", Bids: []domain.PriceLevel{{Price: "0.49", Size: "20"}},
				Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
			},
		},
		ExecutionConstraints: domain.DefaultStrategyExecutionConstraints(),
	}
	response := domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion, CycleID: request.CycleID, InputID: request.InputID,
		Context: request.Context, DecidedAt: decisionAt.Add(time.Second),
		EntryPolicy: &domain.StrategyEntryPolicy{
			Enabled: false, BlockReason: domain.StrategyEntryBlockIncompleteModelCoverage,
		},
		Evaluations: []domain.StrategyEvaluation{
			{
				DecisionID: "exit-1", PredictionID: prediction.PredictionID,
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
				OutcomeIndex: 0, TokenID: prediction.Outcomes[0].TokenID,
				Action: domain.StrategyActionSubmit, ReasonCode: domain.StrategyReasonEntrySignal,
				Evidence: domain.StrategyEvidence{Probability: prediction.Outcomes[0].Probability},
				// Deliberately omit Order: the degraded-cycle gate must not let a
				// non-executable BUY proposal suppress an independent safe exit.
			},
			{
				DecisionID: "skip-no", PredictionID: prediction.PredictionID,
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
				OutcomeIndex: 1, TokenID: prediction.Outcomes[1].TokenID,
				Action: domain.StrategyActionSkip, ReasonCode: domain.StrategyReasonEdgeTooLow,
				Evidence: domain.StrategyEvidence{Probability: prediction.Outcomes[1].Probability},
			},
		},
		Exits: []domain.StrategyExit{{
			DecisionID: "exit-1", LotID: "lot-1", TokenID: prediction.Outcomes[0].TokenID,
			ReasonCode: domain.StrategyReasonHold48H,
			Order: &domain.StrategyOrderParams{
				Side: domain.SideSell, Type: domain.OrderTypeLimit, WorstPrice: "0.49",
				Size: "12.50", TimeInForce: domain.TimeInForceFOK,
			},
		}},
	}
	intents, err := validateResponseWithEntryPolicy(
		request, response, "polymarket", false, domain.StrategyEntryBlockIncompleteModelCoverage,
	)
	if err != nil {
		t.Fatalf("validateResponseWithEntryPolicy() error = %v", err)
	}
	if len(intents) != 1 || intents[0].Side != domain.SideSell || intents[0].TargetLotID != "lot-1" {
		t.Fatalf("coverage-gated intents = %#v, want only SELL exit", intents)
	}
	response.EntryPolicy.BlockReason = domain.StrategyEntryBlockSubmissionDisabled
	if _, err := validateResponseWithEntryPolicy(
		request, response, "polymarket", false, domain.StrategyEntryBlockIncompleteModelCoverage,
	); err == nil {
		t.Fatal("coverage-gated validation accepted a mismatched operator block reason")
	}
	response.EntryPolicy = nil
	if _, err := validateResponse(request, response, "polymarket"); err == nil {
		t.Fatal("normal entry validation accepted malformed SUBMIT")
	}
}

// validPrediction 构建测试使用的合法输入。
func validPrediction(decisionAt time.Time) domain.Prediction {
	return domain.Prediction{
		PredictionID: "pred-1",
		SourceJobID:  "job-1",
		MarketID:     "market-1",
		ConditionID:  "condition-1",
		Question:     "Will it happen?",
		Domains:      []string{"World/Geopolitics"},
		Outcomes: []domain.PredictionOutcome{
			{Index: 0, Name: "Yes", TokenID: "yes-token", Probability: 0.7},
			{Index: 1, Name: "No", TokenID: "no-token", Probability: 0.3},
		},
		PredictionAsOf: decisionAt.Add(-30 * time.Minute),
		CompletedAt:    decisionAt.Add(-10 * time.Minute),
		AvailableAt:    decisionAt.Add(-9 * time.Minute),
		Model:          domain.PredictionModel{Name: "test"},
	}
}

func completedPredictionExpectation(prediction domain.Prediction, selectionID, selectionRunID int64) domain.PredictionExpectation {
	resultAvailableAt := prediction.AvailableAt
	return domain.PredictionExpectation{
		PredictionID: prediction.PredictionID, SourceJobID: prediction.SourceJobID,
		PredictionModelID: prediction.Model.Name, SelectionID: selectionID, SelectionRunID: selectionRunID,
		MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
		Outcomes:       append([]domain.PredictionOutcome(nil), prediction.Outcomes...),
		PredictionAsOf: prediction.PredictionAsOf, TaskAvailableAt: prediction.PredictionAsOf,
		Status: domain.PredictionExpectationCompleted, ResultAvailableAt: &resultAvailableAt,
	}
}

func pendingPredictionExpectation(prediction domain.Prediction, selectionID, selectionRunID int64) domain.PredictionExpectation {
	expectation := completedPredictionExpectation(prediction, selectionID, selectionRunID)
	expectation.Status = domain.PredictionExpectationPending
	expectation.ResultAvailableAt = nil
	return expectation
}

func completedPredictionExpectations(predictions []domain.Prediction, selectionID, selectionRunID int64) []domain.PredictionExpectation {
	result := make([]domain.PredictionExpectation, len(predictions))
	for index, prediction := range predictions {
		result[index] = completedPredictionExpectation(prediction, selectionID, selectionRunID)
	}
	return result
}

// testBinding 实现当前测试场景所需的辅助行为。
func testBinding() domain.StrategyExecutionContext {
	return domain.StrategyExecutionContext{
		ModelID:            "test",
		StrategyID:         "strategy-v2",
		ExecutionAccountID: "account-test-v2",
	}
}

func testExecutionBinding() domain.StrategyExecutionBinding {
	context := testBinding()
	return domain.StrategyExecutionBinding{
		ModelID:            context.ModelID,
		StrategyID:         context.StrategyID,
		ExecutionAccountID: context.ExecutionAccountID,
	}
}

// fourWalletBindings gives every wallet its own strategy, so no wallet waits
// for another model's leader (see the leader gate tests for that rule).
func fourWalletBindings() []domain.StrategyExecutionBinding {
	return []domain.StrategyExecutionBinding{
		{PredictionModelID: "echo-producer-v7", ModelID: "echo", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "main"},
		{PredictionModelID: "echo-producer-v7", ModelID: "echo", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-1"},
		{PredictionModelID: "gemini-3.6-flash", ModelID: "gemini_masked", StrategyID: "gemini_strategy_a", ExecutionAccountID: "wallet-2"},
		{PredictionModelID: "gemini-3.6-flash", ModelID: "gemini_masked", StrategyID: "gemini_strategy_b", ExecutionAccountID: "wallet-3"},
	}
}

func newTestService(params Params) (*Service, error) {
	if params.SnapshotRecorder == nil {
		params.SnapshotRecorder = &fakeOrderBookSnapshotRecorder{}
	}
	if params.PredictionSourceModes == nil {
		params.PredictionSourceModes = make(map[string]domain.PredictionSourceMode)
		for _, rawBinding := range params.Bindings {
			binding := rawBinding.Normalize()
			mode := domain.PredictionSourceModeDirect
			if binding.ModelID == "gemini_masked" {
				mode = domain.PredictionSourceModeSandbox
			}
			params.PredictionSourceModes[binding.PredictionModelID] = mode
		}
	}
	return New(params)
}

func strategySwitchTestBindings(prediction domain.Prediction) []domain.StrategyExecutionBinding {
	return []domain.StrategyExecutionBinding{
		{PredictionModelID: prediction.Model.Name, ModelID: "test", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "account-active"},
		{PredictionModelID: prediction.Model.Name, ModelID: "test", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "account-strategy-off"},
	}
}

// TestRunSkipsStrategyDisabledBindingWhileOtherBindingSubmits verifies the
// narrow "do not send this wallet to the strategy" switch: the disabled binding
// is neither queried for position lots nor sent to the strategy, while the other
// binding runs and submits normally and the disabled binding is not quarantined.
func TestRunSkipsStrategyDisabledBindingWhileOtherBindingSubmits(t *testing.T) {
	decisionAt := time.Date(2026, 9, 2, 4, 20, 0, 0, time.UTC)
	prediction := validPrediction(decisionAt)
	books := make([]domain.OrderBookSnapshot, 0, len(prediction.Outcomes))
	for _, outcome := range prediction.Outcomes {
		books = append(books, domain.OrderBookSnapshot{
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
			OutcomeIndex: outcome.Index, TokenID: outcome.TokenID, Status: domain.OrderBookStatusOK,
			SourceAt: decisionAt, ObservedAt: decisionAt.Add(time.Second),
			DepthLimit: domain.StrategyOrderBookDepth, TickSize: "0.01", MinOrderSize: "1",
			Bids: []domain.PriceLevel{{Price: "0.48", Size: "20"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
		})
	}
	strategy := &fakeStrategy{response: domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion,
		DecidedAt:     decisionAt.Add(2 * time.Second),
		Evaluations: []domain.StrategyEvaluation{
			{
				DecisionID: "decision-submit", PredictionID: prediction.PredictionID,
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
				OutcomeIndex: 0, TokenID: prediction.Outcomes[0].TokenID,
				Action: domain.StrategyActionSubmit, ReasonCode: domain.StrategyReasonEntrySignal,
				Evidence: domain.StrategyEvidence{Probability: 0.7, Edge: "0.20", Metrics: map[string]string{
					"best_ask": "0.50", "near_logdiff_usd": "1.2", "rel_spread": "0.04",
					"MOM": "0.01", "MACD_SIGNAL": "0.02",
				}},
				Order: &domain.StrategyOrderParams{
					Side: domain.SideBuy, Type: domain.OrderTypeLimit, WorstPrice: "0.50",
					Size: "5", TimeInForce: domain.TimeInForceFOK,
				},
			},
			{
				DecisionID: "decision-skip", PredictionID: prediction.PredictionID,
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
				OutcomeIndex: 1, TokenID: prediction.Outcomes[1].TokenID,
				Action: domain.StrategyActionSkip, ReasonCode: domain.StrategyReasonInvalidBook,
				Evidence: domain.StrategyEvidence{Probability: 0.3},
			},
		},
	}}
	recorder := &fakeRecorder{}
	executor := &fakeExecutor{}
	positionSource := &quarantinePositionSource{rejectedAccount: "account-strategy-off"}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "snapshot-strategy-switch",
			DecisionAt: decisionAt, GeneratedAt: decisionAt.Add(time.Second),
			Predictions: []domain.Prediction{prediction},
			ExpectedPredictions: []domain.PredictionExpectation{
				completedPredictionExpectation(prediction, 1, 1),
			},
		}},
		PositionSource: positionSource, OrderBookSource: &fakeOrderBookSource{books: books},
		Strategy: strategy,
		Recorder: recorder, Executor: executor, SubmitEnabled: true,
		StrategyDisabledAccounts:     []string{"account-strategy-off"},
		RequireCompleteModelCoverage: true,
		Bindings:                     strategySwitchTestBindings(prediction),
		Venue:                        "polymarket-paper", Now: func() time.Time { return decisionAt.Add(5 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, runErr := service.Run(context.Background(), decisionAt)
	if runErr != nil {
		t.Fatalf("Run() error = %v", runErr)
	}
	if len(result.Runs) != 2 || len(recorder.claimedOutputs) != 1 || len(recorder.claimedSubmissionEnabled) != 1 {
		t.Fatalf("runs/outputs/modes = %d/%d/%#v", len(result.Runs), len(recorder.claimedOutputs), recorder.claimedSubmissionEnabled)
	}
	active, disabled := result.Runs[0], result.Runs[1]
	if active.Context.ExecutionAccountID != "account-active" || disabled.Context.ExecutionAccountID != "account-strategy-off" {
		t.Fatalf("run order = %#v", result.Runs)
	}
	if !active.OrderSubmissionEnabled || active.AccountStrategyDisabled || active.AccountSubmissionDisabled ||
		disabled.OrderSubmissionEnabled || !disabled.AccountStrategyDisabled || disabled.AccountSubmissionDisabled {
		t.Fatalf("binding switch flags = %#v", result.Runs)
	}
	if len(disabled.Intents) != 0 || disabled.Error != nil || disabled.Request.CycleID != "" || disabled.Response.CycleID != "" {
		t.Fatalf("strategy-disabled run = %#v, want skipped binding without error or request", disabled)
	}
	if len(executor.intents) != 1 || executor.intents[0].ExecutionAccountID != "account-active" ||
		len(recorder.deliveries) != 1 || recorder.deliveries[0].Intent.ExecutionAccountID != "account-active" {
		t.Fatalf("executed=%#v deliveries=%#v, want active binding only", executor.intents, recorder.deliveries)
	}
	if len(positionSource.calls) != 1 || positionSource.calls[0] != "account-active" ||
		strategy.request.Context.ExecutionAccountID != "account-active" {
		t.Fatalf("strategy-disabled dependencies were called: positions=%#v strategy=%#v", positionSource.calls, strategy.request.Context)
	}
}

// TestNewKeepsStrategyDisabledAccountsInDeliveryCohorts pins the difference
// from quarantine: a strategy-disabled account still recovers and delivers
// intents that were persisted before the switch was turned on.
func TestNewKeepsStrategyDisabledAccountsInDeliveryCohorts(t *testing.T) {
	prediction := validPrediction(time.Date(2026, 9, 2, 4, 20, 0, 0, time.UTC))
	service, err := newTestService(Params{
		PredictionSource:             fakePredictionSource{},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     &fakeStrategy{},
		Recorder:                     &fakeRecorder{},
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		StrategyDisabledAccounts:     []string{"account-strategy-off"},
		EntryDisabledAccounts:        []string{"account-strategy-off"},
		RequireCompleteModelCoverage: true,
		Bindings:                     strategySwitchTestBindings(prediction),
		Venue:                        "polymarket-paper",
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	cohorts := service.deliveryCohorts()
	if len(cohorts) != 2 ||
		len(cohorts[0].executionAccountIDs) != 1 || cohorts[0].executionAccountIDs[0] != "account-active" || cohorts[0].side != "" ||
		len(cohorts[1].executionAccountIDs) != 1 || cohorts[1].executionAccountIDs[0] != "account-strategy-off" || cohorts[1].side != domain.SideSell {
		t.Fatalf("delivery cohorts = %#v, want strategy-disabled account kept as sell-only cohort", cohorts)
	}
	if len(service.strategyBindings) != 1 || service.strategyBindings[0].ExecutionAccountID != "account-active" ||
		len(service.activeBindings) != 2 {
		t.Fatalf("strategy=%#v active=%#v", service.strategyBindings, service.activeBindings)
	}
}

func TestNewRejectsInvalidStrategyDisabledAccounts(t *testing.T) {
	prediction := validPrediction(time.Date(2026, 9, 2, 4, 20, 0, 0, time.UTC))
	for _, test := range []struct {
		name     string
		accounts []string
		want     string
	}{
		{name: "every binding", accounts: []string{"account-active", "account-strategy-off"}, want: "cannot exclude every active decision binding"},
		{name: "unbound", accounts: []string{"wallet-3"}, want: `strategy-disabled account "wallet-3" is not a configured binding`},
		{name: "duplicate", accounts: []string{"account-active", "account-active"}, want: `duplicate strategy-disabled account "account-active"`},
		{name: "empty", accounts: []string{" "}, want: "strategy-disabled account 0 is empty"},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := newTestService(Params{
				PredictionSource:             fakePredictionSource{},
				PositionSource:               fakePositionSource{},
				OrderBookSource:              &fakeOrderBookSource{},
				Strategy:                     &fakeStrategy{},
				Recorder:                     &fakeRecorder{},
				Executor:                     &fakeExecutor{},
				SubmitEnabled:                true,
				StrategyDisabledAccounts:     test.accounts,
				RequireCompleteModelCoverage: true,
				Bindings:                     strategySwitchTestBindings(prediction),
				Venue:                        "polymarket-paper",
			})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("New() error = %v, want %q", err, test.want)
			}
		})
	}
}

// TestNewRejectsStrategyDisablingEveryBindingLeftByQuarantine covers the
// combined case: quarantine removes one binding and the strategy switch must
// not silence the only remaining one.
func TestNewRejectsStrategyDisablingEveryBindingLeftByQuarantine(t *testing.T) {
	prediction := validPrediction(time.Date(2026, 9, 2, 4, 20, 0, 0, time.UTC))
	_, err := newTestService(Params{
		PredictionSource:             fakePredictionSource{},
		PositionSource:               fakePositionSource{},
		OrderBookSource:              &fakeOrderBookSource{},
		Strategy:                     &fakeStrategy{},
		Recorder:                     &fakeRecorder{},
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		SubmissionDisabledAccounts:   []string{"account-strategy-off"},
		StrategyDisabledAccounts:     []string{"account-active"},
		RequireCompleteModelCoverage: true,
		Bindings:                     strategySwitchTestBindings(prediction),
		Venue:                        "polymarket-paper",
	})
	if err == nil || !strings.Contains(err.Error(), "strategy-disabled accounts cannot exclude every active decision binding") {
		t.Fatalf("New() error = %v", err)
	}
}

// kalshiPrediction returns a fresh Kalshi market prediction for the same
// upstream model as validPrediction so both venues route to one binding.
func kalshiPrediction(decisionAt time.Time) domain.Prediction {
	prediction := validPrediction(decisionAt)
	prediction.PredictionID = "pred-kalshi"
	prediction.SourceJobID = "job-kalshi"
	prediction.MarketSource = domain.MarketSourceKalshi
	prediction.MarketID = "KXTEST"
	prediction.ConditionID = "kalshi:KXTEST"
	prediction.Question = "Will the Kalshi market resolve yes?"
	prediction.Outcomes = []domain.PredictionOutcome{
		{Index: 0, Name: "Yes", OutcomeID: "YES", TokenID: "kalshi:KXTEST:YES", Probability: 0.6},
		{Index: 1, Name: "No", OutcomeID: "NO", TokenID: "kalshi:KXTEST:NO", Probability: 0.4},
	}
	return prediction
}

// mixedVenueSkipEvaluations builds one SKIP evaluation per outcome so the
// strategy response validates against whatever predictions the request holds.
func mixedVenueSkipEvaluations(predictions ...domain.Prediction) []domain.StrategyEvaluation {
	evaluations := make([]domain.StrategyEvaluation, 0, 2*len(predictions))
	for _, prediction := range predictions {
		for _, outcome := range prediction.Outcomes {
			evaluations = append(evaluations, domain.StrategyEvaluation{
				DecisionID: prediction.PredictionID + ":" + outcome.TokenID, PredictionID: prediction.PredictionID,
				MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
				OutcomeIndex: outcome.Index, TokenID: outcome.TokenID,
				Action: domain.StrategyActionSkip, ReasonCode: domain.StrategyReasonInvalidBook,
				Evidence: domain.StrategyEvidence{Probability: outcome.Probability},
			})
		}
	}
	return evaluations
}

func polymarketBooks(decisionAt time.Time, prediction domain.Prediction) []domain.OrderBookSnapshot {
	books := make([]domain.OrderBookSnapshot, 0, len(prediction.Outcomes))
	for _, outcome := range prediction.Outcomes {
		books = append(books, domain.OrderBookSnapshot{
			MarketID: prediction.MarketID, ConditionID: prediction.ConditionID,
			OutcomeIndex: outcome.Index, TokenID: outcome.TokenID, Status: domain.OrderBookStatusOK,
			SourceAt: decisionAt, ObservedAt: decisionAt.Add(time.Second),
			DepthLimit: domain.StrategyOrderBookDepth, TickSize: "0.01", MinOrderSize: "1",
			Bids: []domain.PriceLevel{{Price: "0.48", Size: "20"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
		})
	}
	return books
}

func mixedVenueSnapshot(decisionAt time.Time, predictions ...domain.Prediction) domain.PredictionSnapshot {
	return domain.PredictionSnapshot{
		SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-mixed-venue",
		DecisionAt: decisionAt, CompletedAfter: decisionAt.Add(-3 * time.Hour), GeneratedAt: decisionAt.Add(time.Second),
		Predictions:         predictions,
		ExpectedPredictions: completedPredictionExpectations(predictions, 1, 1),
	}
}

// unconditionalExitFixture 构建一条持仓不足 48 小时、盘口很薄的退出输入，用来验证
// Trading 不再对策略 SELL 施加持有时长、价格保护和深度门禁。
func unconditionalExitFixture(decisionAt time.Time) (domain.StrategyDecisionRequest, domain.StrategyDecisionResponse) {
	request := domain.StrategyDecisionRequest{
		SchemaVersion: domain.StrategyInputSchemaVersion, CycleID: "cycle-exit", InputID: "input-exit",
		Context: testBinding(), DecisionAt: decisionAt,
		Positions: []domain.StrategyPositionLot{{
			LotID: "lot-1", MarketID: "market-1", ConditionID: "condition-1",
			OutcomeIndex: 0, OutcomeName: "Yes", TokenID: "yes-token", NegRisk: false,
			EnteredAt: decisionAt.Add(-time.Hour), Shares: "12.50", EntryPrice: "0.40",
		}},
		OrderBooks: []domain.OrderBookSnapshot{{
			MarketID: "market-1", ConditionID: "condition-1", OutcomeIndex: 0, TokenID: "yes-token",
			Status: domain.OrderBookStatusOK, SourceAt: decisionAt.Add(-time.Minute), ObservedAt: decisionAt,
			DepthLimit: domain.StrategyOrderBookDepth, TickSize: "0.01", MinOrderSize: "5",
			Bids: []domain.PriceLevel{{Price: "0.49", Size: "2"}},
			Asks: []domain.PriceLevel{{Price: "0.50", Size: "20"}},
		}},
		ExecutionConstraints: domain.DefaultStrategyExecutionConstraints(),
	}
	response := domain.StrategyDecisionResponse{
		SchemaVersion: domain.StrategyOutputSchemaVersion, CycleID: request.CycleID, InputID: request.InputID,
		Context: request.Context, DecidedAt: decisionAt.Add(time.Second), Evaluations: []domain.StrategyEvaluation{},
		Exits: []domain.StrategyExit{{
			DecisionID: "exit-1", LotID: "lot-1", TokenID: "yes-token", ReasonCode: "STOP_LOSS",
			Order: &domain.StrategyOrderParams{
				Side: domain.SideSell, Type: domain.OrderTypeLimit, WorstPrice: "0.60", Size: "12.50", TimeInForce: domain.TimeInForceFOK,
			},
		}},
	}
	return request, response
}

// TestValidateResponseBuildsSellExitWithoutHoldPriceOrDepthGates 验证策略 SELL 在持仓不足
// 48 小时、reason_code 不是 HOLD_48H、worst_price 高于快照 best bid、数量超过可见深度且
// 低于 min_order_size 时仍然生成退出 intent，价格和数量原样保留。
func TestValidateResponseBuildsSellExitWithoutHoldPriceOrDepthGates(t *testing.T) {
	decisionAt := time.Date(2026, 9, 9, 8, 0, 0, 0, time.UTC)
	request, response := unconditionalExitFixture(decisionAt)

	intents, err := validateResponse(request, response, "polymarket")
	if err != nil {
		t.Fatalf("validateResponse() error = %v", err)
	}
	if len(intents) != 1 {
		t.Fatalf("intents = %#v, want exactly one SELL exit", intents)
	}
	intent := intents[0]
	if intent.Side != domain.SideSell || intent.TargetLotID != "lot-1" || intent.WorstPrice != "0.60" ||
		intent.Price != "0.60" || intent.Size != "12.50" || intent.TimeInForce != domain.TimeInForceFOK {
		t.Fatalf("exit intent = %#v", intent)
	}
	if intent.DecisionQuotes != nil {
		t.Fatalf("SELL decision quotes = %#v, want nil", intent.DecisionQuotes)
	}
	if intent.Metadata["strategy_reason_code"] != "STOP_LOSS" || intent.Metadata["strategy_reference_price"] != "0.49" {
		t.Fatalf("exit metadata = %#v", intent.Metadata)
	}
	if intent.MarketSnapshotAt == nil || !intent.MarketSnapshotAt.Equal(decisionAt.Add(-time.Minute)) {
		t.Fatalf("market_snapshot_at = %v, want frozen book source time", intent.MarketSnapshotAt)
	}
}

// TestValidateResponseBuildsSellExitWithoutUsableOrderbook 验证该 token 的冻结盘口缺失或
// 出错时退出仍然生成，market_snapshot_at 退回决策时间且不记录参考价。
func TestValidateResponseBuildsSellExitWithoutUsableOrderbook(t *testing.T) {
	decisionAt := time.Date(2026, 9, 9, 8, 0, 0, 0, time.UTC)
	for _, name := range []string{"error", "missing"} {
		t.Run(name, func(t *testing.T) {
			request, response := unconditionalExitFixture(decisionAt)
			if name == "error" {
				request.OrderBooks[0].Status = domain.OrderBookStatusError
				request.OrderBooks[0].Bids = nil
				request.OrderBooks[0].Asks = nil
			} else {
				request.OrderBooks = nil
			}
			intents, err := validateResponse(request, response, "polymarket")
			if err != nil {
				t.Fatalf("validateResponse() error = %v", err)
			}
			if len(intents) != 1 || intents[0].MarketSnapshotAt == nil || !intents[0].MarketSnapshotAt.Equal(decisionAt) {
				t.Fatalf("intents = %#v, want SELL exit anchored to decision_at", intents)
			}
			if _, found := intents[0].Metadata["strategy_reference_price"]; found {
				t.Fatalf("metadata = %#v, want no reference price without a usable book", intents[0].Metadata)
			}
		})
	}
}

// TestValidateResponseStillRejectsMalformedExit 验证退出的身份和格式校验仍然存在。
func TestValidateResponseStillRejectsMalformedExit(t *testing.T) {
	decisionAt := time.Date(2026, 9, 9, 8, 0, 0, 0, time.UTC)
	expiresAt := decisionAt.Add(time.Hour)
	tests := []struct {
		name   string
		mutate func(*domain.StrategyExit)
	}{
		{name: "missing reason code", mutate: func(exit *domain.StrategyExit) { exit.ReasonCode = "" }},
		{name: "unknown lot", mutate: func(exit *domain.StrategyExit) { exit.LotID = "lot-404" }},
		{name: "token does not match lot", mutate: func(exit *domain.StrategyExit) { exit.TokenID = "no-token" }},
		{name: "missing order", mutate: func(exit *domain.StrategyExit) { exit.Order = nil }},
		{name: "size exceeds lot", mutate: func(exit *domain.StrategyExit) { exit.Order.Size = "12.51" }},
		{name: "buy side", mutate: func(exit *domain.StrategyExit) { exit.Order.Side = domain.SideBuy }},
		{name: "expires_at set", mutate: func(exit *domain.StrategyExit) { exit.Order.ExpiresAt = &expiresAt }},
		{name: "gtc", mutate: func(exit *domain.StrategyExit) { exit.Order.TimeInForce = domain.TimeInForceGTC }},
		{name: "price above one", mutate: func(exit *domain.StrategyExit) { exit.Order.WorstPrice = "1.01" }},
		{name: "zero price", mutate: func(exit *domain.StrategyExit) { exit.Order.WorstPrice = "0" }},
		{name: "size precision", mutate: func(exit *domain.StrategyExit) { exit.Order.Size = "1.234" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request, response := unconditionalExitFixture(decisionAt)
			test.mutate(&response.Exits[0])
			if _, err := validateResponse(request, response, "polymarket"); err == nil {
				t.Fatal("validateResponse() accepted a malformed exit")
			}
		})
	}
}

// TestBuildInputTargetsAcceptsKalshiLotOnPredictedToken checks that a Kalshi
// lot on a token that also has a prediction resolves to the identical target.
func TestBuildInputTargetsAcceptsKalshiLotOnPredictedToken(t *testing.T) {
	decisionAt := time.Date(2026, 9, 5, 4, 20, 0, 0, time.UTC)
	kalshi := kalshiPrediction(decisionAt)
	lot := domain.StrategyPositionLot{
		LotID: "lot-same", MarketSource: domain.MarketSourceKalshi, MarketID: "KXTEST", ConditionID: "kalshi:KXTEST",
		OutcomeIndex: 1, OutcomeName: "No", TokenID: "kalshi:KXTEST:NO",
	}
	targets, err := buildInputTargets([]domain.Prediction{kalshi}, []domain.StrategyPositionLot{lot})
	if err != nil || len(targets) != 2 {
		t.Fatalf("buildInputTargets() = %#v, %v, want the two predicted Kalshi outcomes without conflict", targets, err)
	}
	broken := lot
	broken.TokenID = "kalshi:OTHER:NO"
	if _, err := buildInputTargets(nil, []domain.StrategyPositionLot{broken}); err == nil {
		t.Fatal("a Kalshi lot whose token does not match its condition must be rejected")
	}
}

const testKalshiAccount = "kalshi:account-test-v2"

// venueAccountBindings returns one Polymarket account and one Kalshi account
// that share the model and the strategy.
func venueAccountBindings() []domain.StrategyExecutionBinding {
	polymarket := testExecutionBinding()
	kalshi := polymarket
	kalshi.ExecutionAccountID = testKalshiAccount
	kalshi.MarketSource = domain.MarketSourceKalshi
	return []domain.StrategyExecutionBinding{polymarket, kalshi}
}

// venueAccountPositions gives each account one lot of its own venue. The
// lots were opened by another model and strategy: ownership is the account.
func venueAccountPositions(decisionAt time.Time, polymarket domain.Prediction) accountPositionSource {
	outcomeIndex := 0
	negRisk := false
	return accountPositionSource{
		testBinding().ExecutionAccountID: {{
			LotID: "lot-poly", ExecutionAccountID: testBinding().ExecutionAccountID, MarketID: polymarket.MarketID,
			ConditionID: polymarket.ConditionID, TokenID: polymarket.Outcomes[0].TokenID,
			OutcomeIndex: &outcomeIndex, OutcomeName: polymarket.Outcomes[0].Name, NegRisk: &negRisk,
			ModelID: "deepseek_masked", StrategyID: domain.StrategyIDMultfactorV1,
			RemainingShares: "10", AverageEntryPrice: "0.40", Status: domain.PositionLotOpen,
			OpenedAt: decisionAt.Add(-49 * time.Hour),
		}},
		testKalshiAccount: {{
			LotID: "lot-kalshi", ExecutionAccountID: testKalshiAccount,
			MarketID: "KXLOT", ConditionID: "kalshi:KXLOT", TokenID: "kalshi:KXLOT:YES",
			OutcomeIndex: &outcomeIndex, OutcomeName: "Yes", NegRisk: &negRisk,
			ModelID: "gemini_masked", StrategyID: "brier_mid_edge_once",
			RemainingShares: "12", AverageEntryPrice: "0.35", Status: domain.PositionLotOpen,
			OpenedAt: decisionAt.Add(-49 * time.Hour),
		}},
	}
}

type routeAllowlist map[string]bool

func (allowlist routeAllowlist) StrategyInputEnabled(binding domain.StrategyExecutionBinding) bool {
	return allowlist[binding.ExecutionAccountID]
}

func requestsByAccount(strategy *matrixStrategy) map[string]domain.StrategyDecisionRequest {
	requests := make(map[string]domain.StrategyDecisionRequest, len(strategy.requests))
	for _, request := range strategy.requests {
		requests[request.Context.ExecutionAccountID] = request
	}
	return requests
}

// TestRunGivesEachAccountOnlyItsOwnVenue is the core contract of first-class
// Kalshi accounts: the Polymarket account and the Kalshi account each get one
// strategy request with only their venue's predictions, lots and books, under
// distinct cycle ids, and lots opened by another model or strategy are still
// handed to the account's current strategy.
func TestRunGivesEachAccountOnlyItsOwnVenue(t *testing.T) {
	decisionAt := time.Date(2026, 9, 5, 4, 20, 0, 0, time.UTC)
	polymarket := validPrediction(decisionAt)
	kalshi := kalshiPrediction(decisionAt)
	bookSource := &fakeOrderBookSource{books: polymarketBooks(decisionAt, polymarket)}
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: mixedVenueSnapshot(decisionAt, polymarket, kalshi)},
		PositionSource:   venueAccountPositions(decisionAt, polymarket),
		OrderBookSource:  bookSource,
		Strategy:         strategy,
		Recorder:         &fakeRecorder{},
		RouteInputPolicy: routeAllowlist{testBinding().ExecutionAccountID: true, testKalshiAccount: true},
		Bindings:         venueAccountBindings(),
		Venue:            "polymarket-paper",
		Now:              func() time.Time { return decisionAt.Add(5 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	requests := requestsByAccount(strategy)
	if len(strategy.requests) != 2 || len(requests) != 2 {
		t.Fatalf("strategy requests = %d, want one per account", len(strategy.requests))
	}
	pm, ks := requests[testBinding().ExecutionAccountID], requests[testKalshiAccount]
	if pm.CycleID == ks.CycleID {
		t.Fatalf("both accounts share cycle id %q", pm.CycleID)
	}
	if len(pm.Predictions) != 1 || pm.Predictions[0].PredictionID != polymarket.PredictionID {
		t.Fatalf("Polymarket request predictions = %#v", pm.Predictions)
	}
	if len(pm.Positions) != 1 || pm.Positions[0].LotID != "lot-poly" || pm.Positions[0].MarketSource != "" {
		t.Fatalf("Polymarket request positions = %#v, want lot-poly with the legacy empty market_source", pm.Positions)
	}
	for _, book := range pm.OrderBooks {
		if book.MarketSource.Normalize() == domain.MarketSourceKalshi || strings.HasPrefix(book.TokenID, "kalshi:") {
			t.Fatalf("Polymarket request carries Kalshi book %#v", book)
		}
	}
	if len(ks.Predictions) != 1 || ks.Predictions[0].PredictionID != kalshi.PredictionID {
		t.Fatalf("Kalshi request predictions = %#v", ks.Predictions)
	}
	if len(ks.Positions) != 1 || ks.Positions[0].LotID != "lot-kalshi" || ks.Positions[0].MarketSource != domain.MarketSourceKalshi {
		t.Fatalf("Kalshi request positions = %#v", ks.Positions)
	}
	for _, book := range ks.OrderBooks {
		if book.MarketSource.Normalize() != domain.MarketSourceKalshi {
			t.Fatalf("Kalshi request carries non-Kalshi book %#v", book)
		}
	}
	for _, request := range []domain.StrategyDecisionRequest{pm, ks} {
		for _, prediction := range request.Predictions {
			if prediction.Model.Name != testBinding().ModelID {
				t.Fatalf("prediction model = %q, want the binding model", prediction.Model.Name)
			}
		}
	}
	// Each account captures only its own venue's books.
	var kalshiLotTarget bool
	kalshiTargets := 0
	if len(bookSource.calls) != 2 {
		t.Fatalf("book captures = %#v, want one per account", bookSource.calls)
	}
	for _, call := range bookSource.calls {
		venue := call[0].MarketSource.Normalize()
		for _, target := range call {
			if target.MarketSource.Normalize() != venue {
				t.Fatalf("one capture mixes venues: %#v", call)
			}
			if venue == domain.MarketSourceKalshi {
				kalshiTargets++
			}
			if target.TokenID == "kalshi:KXLOT:YES" && target.OutcomeID == "YES" {
				kalshiLotTarget = true
			}
		}
	}
	if kalshiTargets != 3 || !kalshiLotTarget {
		t.Fatalf("book targets = %#v, want both Kalshi outcomes and the Kalshi lot token", bookSource.calls)
	}
	if len(result.Runs) != 2 {
		t.Fatalf("runs = %#v", result.Runs)
	}
	for _, run := range result.Runs {
		if run.Error != nil || run.RouteUnavailable || run.PredictionCount != 1 || run.PositionCount != 1 {
			t.Fatalf("run = %#v, want one prediction and one lot without error", run)
		}
	}
}

func TestRunSkipsKalshiAccountWithoutTradableRoute(t *testing.T) {
	decisionAt := time.Date(2026, 9, 5, 4, 20, 0, 0, time.UTC)
	polymarket := validPrediction(decisionAt)
	kalshi := kalshiPrediction(decisionAt)
	bookSource := &fakeOrderBookSource{books: polymarketBooks(decisionAt, polymarket)}
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: mixedVenueSnapshot(decisionAt, polymarket, kalshi)},
		PositionSource:   venueAccountPositions(decisionAt, polymarket),
		OrderBookSource:  bookSource,
		Strategy:         strategy,
		Recorder:         &fakeRecorder{},
		RouteInputPolicy: routeAllowlist{testBinding().ExecutionAccountID: true},
		Bindings:         venueAccountBindings(),
		Venue:            "polymarket-paper",
		Now:              func() time.Time { return decisionAt.Add(5 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), decisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(strategy.requests) != 1 || strategy.requests[0].Context.ExecutionAccountID != testBinding().ExecutionAccountID {
		t.Fatalf("strategy requests = %#v, want only the Polymarket account", strategy.requests)
	}
	for _, target := range bookSource.targets {
		if target.MarketSource.Normalize() == domain.MarketSourceKalshi || strings.HasPrefix(target.TokenID, "kalshi:") {
			t.Fatalf("book target %#v captured for an account without a tradable route", target)
		}
	}
	for _, run := range result.Runs {
		switch run.Context.ExecutionAccountID {
		case testKalshiAccount:
			if !run.RouteUnavailable || run.Error != nil || run.PredictionCount != 1 {
				t.Fatalf("Kalshi run = %#v, want route unavailable with its one prediction counted", run)
			}
		case testBinding().ExecutionAccountID:
			if run.RouteUnavailable || run.Error != nil {
				t.Fatalf("Polymarket run = %#v", run)
			}
		default:
			t.Fatalf("unexpected run %#v", run)
		}
	}
}

func TestRunCapturesNoKalshiBookWithoutKalshiAccount(t *testing.T) {
	decisionAt := time.Date(2026, 9, 5, 4, 20, 0, 0, time.UTC)
	polymarket := validPrediction(decisionAt)
	kalshi := kalshiPrediction(decisionAt)
	positions := venueAccountPositions(decisionAt, polymarket)
	delete(positions, testKalshiAccount)
	bookSource := &fakeOrderBookSource{books: polymarketBooks(decisionAt, polymarket)}
	strategy := &matrixStrategy{}
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{snapshot: mixedVenueSnapshot(decisionAt, polymarket, kalshi)},
		PositionSource:   positions,
		OrderBookSource:  bookSource,
		Strategy:         strategy,
		Recorder:         &fakeRecorder{},
		Bindings:         []domain.StrategyExecutionBinding{testExecutionBinding()},
		Venue:            "polymarket-paper",
		Now:              func() time.Time { return decisionAt.Add(5 * time.Second) },
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := service.Run(context.Background(), decisionAt); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if len(bookSource.targets) != 2 {
		t.Fatalf("book targets = %#v, want only the two Polymarket outcomes", bookSource.targets)
	}
	if len(strategy.requests) != 1 || len(strategy.requests[0].Predictions) != 1 ||
		strategy.requests[0].Predictions[0].PredictionID != polymarket.PredictionID {
		t.Fatalf("strategy requests = %#v, want only the Polymarket prediction", strategy.requests)
	}
}

// TestRunRejectsLotOfAnotherVenue keeps lot ownership strict per account: an
// account whose ledger holds a lot of another venue or account is excluded for
// the cycle (no strategy call, not treated as flat), while the other account
// still runs, and the cycle error names the excluded account.
func TestRunRejectsLotOfAnotherVenue(t *testing.T) {
	decisionAt := time.Date(2026, 9, 5, 4, 20, 0, 0, time.UTC)
	polymarket := validPrediction(decisionAt)
	for name, testCase := range map[string]struct {
		mutate  func(accountPositionSource)
		broken  string
		healthy string
	}{
		"Kalshi lot on a Polymarket account": {
			mutate: func(positions accountPositionSource) {
				lot := positions[testKalshiAccount][0]
				lot.ExecutionAccountID = testBinding().ExecutionAccountID
				positions[testBinding().ExecutionAccountID] = append(positions[testBinding().ExecutionAccountID], lot)
			},
			broken: testBinding().ExecutionAccountID, healthy: testKalshiAccount,
		},
		"Polymarket lot on a Kalshi account": {
			mutate: func(positions accountPositionSource) {
				lot := positions[testBinding().ExecutionAccountID][0]
				lot.ExecutionAccountID = testKalshiAccount
				positions[testKalshiAccount] = append(positions[testKalshiAccount], lot)
			},
			broken: testKalshiAccount, healthy: testBinding().ExecutionAccountID,
		},
		"lot of another account": {
			mutate: func(positions accountPositionSource) {
				positions[testBinding().ExecutionAccountID][0].ExecutionAccountID = "someone-else"
			},
			broken: testBinding().ExecutionAccountID, healthy: testKalshiAccount,
		},
	} {
		t.Run(name, func(t *testing.T) {
			positions := venueAccountPositions(decisionAt, polymarket)
			testCase.mutate(positions)
			strategy := &matrixStrategy{}
			service, err := newTestService(Params{
				PredictionSource: fakePredictionSource{snapshot: mixedVenueSnapshot(decisionAt, polymarket)},
				PositionSource:   positions,
				OrderBookSource:  &fakeOrderBookSource{books: polymarketBooks(decisionAt, polymarket)},
				Strategy:         strategy,
				Recorder:         &fakeRecorder{},
				Bindings:         venueAccountBindings(),
				Venue:            "polymarket-paper",
				Now:              func() time.Time { return decisionAt.Add(5 * time.Second) },
			})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			result, err := service.Run(context.Background(), decisionAt)
			if err == nil || !strings.Contains(err.Error(), testCase.broken) {
				t.Fatalf("Run() error = %v, want an error naming %s", err, testCase.broken)
			}
			requests := requestsByAccount(strategy)
			if _, called := requests[testCase.broken]; called {
				t.Fatalf("strategy was called with an inconsistent ledger for %s", testCase.broken)
			}
			if _, called := requests[testCase.healthy]; !called || len(strategy.requests) != 1 {
				t.Fatalf("strategy requests = %d, want exactly one for healthy account %s", len(strategy.requests), testCase.healthy)
			}
			for _, run := range result.Runs {
				switch run.Context.ExecutionAccountID {
				case testCase.broken:
					if !run.InputUnavailable || run.FailureStage != FailureStagePositions || run.Error == nil {
						t.Fatalf("broken run = %#v, want input unavailable at positions", run)
					}
				case testCase.healthy:
					if run.Error != nil || run.InputUnavailable {
						t.Fatalf("healthy run = %#v", run)
					}
				}
			}
		})
	}
}

func TestNewAllowsAccountsToShareModelAndStrategy(t *testing.T) {
	service, err := newTestService(Params{
		PredictionSource: fakePredictionSource{}, PositionSource: accountPositionSource{},
		OrderBookSource: &fakeOrderBookSource{}, Strategy: &matrixStrategy{}, Recorder: &fakeRecorder{},
		Bindings: []domain.StrategyExecutionBinding{
			{ModelID: "v4.1 flash", StrategyID: "brier_mid_edge_once", ExecutionAccountID: "main"},
			{ModelID: "v4.1 flash", StrategyID: "brier_mid_edge_once", ExecutionAccountID: "wallet-8"},
			{ModelID: "v4.1 flash", StrategyID: "brier_mid_edge_once", ExecutionAccountID: "kalshi:main", MarketSource: domain.MarketSourceKalshi},
		},
		Venue: "polymarket-paper",
	})
	if err != nil || service == nil {
		t.Fatalf("New() error = %v", err)
	}
	if _, err := newTestService(Params{
		PredictionSource: fakePredictionSource{}, PositionSource: accountPositionSource{},
		OrderBookSource: &fakeOrderBookSource{}, Strategy: &matrixStrategy{}, Recorder: &fakeRecorder{},
		Bindings: []domain.StrategyExecutionBinding{
			{ModelID: "m", StrategyID: "s", ExecutionAccountID: "main", MarketSource: domain.MarketSourceKalshi},
		},
		Venue: "polymarket-paper",
	}); err == nil {
		t.Fatal("New() accepted a Kalshi binding on a Polymarket account identity")
	}
}

// TestNormalizeBindingsKeepsConfigurationOrder: accounts run in configuration
// order inside each venue lane (the venues run in parallel). Durable delivery
// recovery, which runs before the lanes, still drains Polymarket accounts
// first.
func TestNormalizeBindingsKeepsConfigurationOrder(t *testing.T) {
	bindings, err := normalizeBindings([]domain.StrategyExecutionBinding{
		{ModelID: "v4.1 flash", StrategyID: "brier_mid_edge_once", ExecutionAccountID: "kalshi:main", MarketSource: domain.MarketSourceKalshi},
		{ModelID: "v4.1 flash", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-7"},
		{ModelID: "v4.1 flash", StrategyID: "brier_mid_edge_once", ExecutionAccountID: "main"},
		{ModelID: "v4.1 flash", StrategyID: domain.StrategyIDMultfactorV1, ExecutionAccountID: "wallet-6"},
	})
	if err != nil {
		t.Fatal(err)
	}
	order := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		order = append(order, binding.ExecutionAccountID)
	}
	if got := strings.Join(order, ","); got != "kalshi:main,wallet-7,main,wallet-6" {
		t.Fatalf("binding order = %s", got)
	}
	if got := strings.Join(executionAccountIDs(bindings), ","); got != "main,wallet-6,wallet-7,kalshi:main" {
		t.Fatalf("delivery account order = %s", got)
	}
}
