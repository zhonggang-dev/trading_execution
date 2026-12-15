package decisioncycle

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/domain"
	"github.com/UniPat-AI/trading_execution/internal/port"
)

const (
	decisionInterval        = 10 * time.Minute
	defaultDeliveryBatch    = 100
	defaultDeliveryStaleAge = 9 * time.Minute
	// defaultStrategyTimeout bounds one strategy call. Four strategy accounts
	// in series stay inside the 8m cycle (4 x 90s = 6m), so one stuck account
	// cannot starve the accounts after it.
	defaultStrategyTimeout = 90 * time.Second
	// defaultPredictionTimeout bounds the one prediction snapshot request.
	defaultPredictionTimeout = 30 * time.Second
)

// Failure stages reported on BindingRunResult.FailureStage.
const (
	FailureStagePositions      = "positions"
	FailureStageTargets        = "targets"
	FailureStageTargetConflict = "target_conflict"
	FailureStageOrderBooks     = "orderbooks"
	FailureStageInput          = "input"
	FailureStageStrategy       = "strategy"
	FailureStageOutput         = "output"
	FailureStageDelivery       = "delivery"
	FailureStageCycleDeadline  = "cycle_deadline"
)

// maxDeliveryConcurrency stays well below the database pool (16): every
// in-flight submission can hold a connection, and reconciliation, the order
// coordinator and heartbeats share the same pool.
const maxDeliveryConcurrency = 8

var (
	ErrInvalidBoundary = errors.New("decision_at is not an exact 10-minute UTC boundary")
	ErrInvalidStrategy = errors.New("strategy response is invalid")
)

// IntentSubmissionPolicy is a fail-closed venue/binding allowlist. It can
// narrow durable delivery, but it does not override account entry gates.
type IntentSubmissionPolicy interface {
	Enabled(domain.OrderIntent) bool
}

// RouteInputPolicy reports whether an account can currently place orders on
// its venue. An account without a tradable route (a Kalshi account whose
// startup preflight failed) is not sent to the strategy, so a strategy never
// decides for an account that cannot act.
type RouteInputPolicy interface {
	StrategyInputEnabled(domain.StrategyExecutionBinding) bool
}

// Params 表示后端使用的 Params 类型。
type Params struct {
	PredictionSource port.PredictionSource
	PositionSource   port.StrategyPositionSource
	OrderBookSource  port.OrderBookSource
	SnapshotRecorder port.OrderBookSnapshotRecorder
	Strategy         port.StrategyClient
	Recorder         port.DecisionRecorder
	Executor         port.OrderExecutor
	AccountGate      port.ExecutionAccountGate
	SubmissionPolicy IntentSubmissionPolicy
	// SubmitEnabled is an independent, fail-closed gate. A disabled cycle still
	// records the validated strategy output but never invokes execution.Submit.
	SubmitEnabled bool
	// SubmissionDisabledAccounts keeps selected bindings in the configured
	// topology while excluding them from automatic data capture, strategy calls,
	// durable delivery, and recovery.
	SubmissionDisabledAccounts []string
	// EntrySubmissionDisabled keeps validated exits executable while
	// suppressing every BUY intent.
	EntrySubmissionDisabled bool
	// EntryDisabledAccounts keeps selected active bindings sell-only while the
	// remaining bindings may emit and deliver BUY intents.
	EntryDisabledAccounts []string
	// StrategyDisabledAccounts keeps selected active bindings in the topology,
	// the account entry gate, and durable intent delivery, but skips their
	// position-lot capture and strategy call. Intents already persisted for
	// those accounts still recover and deliver normally; only new strategy
	// requests stop.
	StrategyDisabledAccounts []string
	// RouteInputPolicy, when set, skips the strategy call for accounts whose
	// venue route is not tradable. Nil treats every account as tradable.
	RouteInputPolicy RouteInputPolicy
	// RequireCompleteModelCoverage keeps live BUY submission fail closed for a
	// binding that has no fresh probability. Coverage is evaluated independently
	// per configured source model; a Market is never required to have results
	// from any other model.
	RequireCompleteModelCoverage bool
	// Bindings has one entry per execution account. Each account trades one
	// venue (MarketSource) and only receives that venue's predictions and lots.
	// The order is the execution order inside each venue, and the first active
	// account of a (venue, strategy) group is that group's leader.
	Bindings []domain.StrategyExecutionBinding
	// Optional defaults for legacy in-process callers. Configured accounts
	// supply their trusted channel directly on each binding.
	PredictionSourceModes map[string]domain.PredictionSourceMode
	Venue                 string
	PredictionLookback    time.Duration
	DeliveryStaleAge      time.Duration
	Now                   func() time.Time
	Logger                *slog.Logger
	// DeliveryConcurrency is how many intents of one wallet's claimed batch are
	// submitted at once. Zero or one keeps strictly sequential delivery. Whatever
	// the value, asset reservation stays in batch order (see
	// port.ReservationSequence).
	DeliveryConcurrency int
	// NotSubmittedReporter is told about BUY decisions that never became an
	// order, so the strategy can release the market it occupied. Optional.
	NotSubmittedReporter NotSubmittedReporter
	// StrategyTimeout bounds one account's strategy call; zero uses 90s. A
	// timeout fails only that account.
	StrategyTimeout time.Duration
	// PredictionTimeout bounds the prediction snapshot request; zero uses
	// 30s. A timeout makes the cycle exit-only.
	PredictionTimeout time.Duration
}

// NotSubmittedReporter reports SUBMIT decisions that were not turned into
// orders. Implementations must not block for long and must not fail the cycle.
type NotSubmittedReporter interface {
	ReportNotSubmitted(
		ctx context.Context,
		execution domain.StrategyExecutionContext,
		decisions []domain.StrategyUndeliveredDecision,
		failureCode, failureReason string,
	)
}

// Service 表示后端使用的 Service 类型。
type Service struct {
	predictionSource             port.PredictionSource
	positionSource               port.StrategyPositionSource
	orderBookSource              port.OrderBookSource
	snapshotRecorder             port.OrderBookSnapshotRecorder
	strategy                     port.StrategyClient
	recorder                     port.DecisionRecorder
	executor                     port.OrderExecutor
	accountGate                  port.ExecutionAccountGate
	submissionPolicy             IntentSubmissionPolicy
	submitEnabled                bool
	submissionDisabledAccounts   []string
	submissionDisabledAccountSet map[string]struct{}
	entrySubmissionDisabled      bool
	entryDisabledAccounts        []string
	entryDisabledAccountSet      map[string]struct{}
	strategyDisabledAccounts     []string
	strategyDisabledAccountSet   map[string]struct{}
	routeInputPolicy             RouteInputPolicy
	requireCompleteModelCoverage bool
	bindings                     []domain.StrategyExecutionBinding
	selectionBindings            []domain.StrategyExecutionBinding
	activeBindings               []domain.StrategyExecutionBinding
	// strategyBindings are the active bindings that still call the strategy;
	// strategyEntryEnabledBindings additionally may emit BUY intents. Their
	// prediction models, plus their group leaders', are the ones a cycle
	// selects (predictionModels).
	strategyBindings             []domain.StrategyExecutionBinding
	strategyEntryEnabledBindings []domain.StrategyExecutionBinding
	// leaders maps every follower account to the leader of its (venue,
	// strategy) group. predictionModels are the source models a cycle selects:
	// those of the strategy accounts that may buy, plus their leaders'.
	leaders                          map[string]domain.StrategyExecutionBinding
	predictionModels                 []string
	entryEnabledBindings             []domain.StrategyExecutionBinding
	activeExecutionAccountIDs        []string
	entryEnabledExecutionAccountIDs  []string
	entryDisabledExecutionAccountIDs []string
	venue                            string
	predictionLookback               time.Duration
	deliveryStaleAge                 time.Duration
	deliveryConcurrency              int
	now                              func() time.Time
	logger                           *slog.Logger
	notSubmittedReporter             NotSubmittedReporter
	strategyTimeout                  time.Duration
	predictionTimeout                time.Duration
}

// IntentResult 表示后端使用的 IntentResult 类型。
type IntentResult struct {
	Intent             domain.OrderIntent
	Result             port.OrderSubmitResult
	DeliveryStatus     domain.DecisionIntentDeliveryStatus
	DeliveryAttempt    int
	SubmissionDisabled bool
	// AwaitingFillEvidence marks a delivery completed as UNKNOWN only because
	// the venue-reported execution is still waiting for confirmed trades.
	AwaitingFillEvidence bool
	Error                error
}

// BindingRunResult 表示后端使用的 BindingRunResult 类型。
type BindingRunResult struct {
	Context                   domain.StrategyExecutionContext
	PredictionModelID         string
	PredictionCount           int
	PositionCount             int
	OrderSubmissionEnabled    bool
	AccountSubmissionDisabled bool
	// AccountStrategyDisabled marks a binding that stayed active but was not
	// sent to the strategy because of StrategyDisabledAccounts.
	AccountStrategyDisabled bool
	// RouteUnavailable marks an account that was not sent to the strategy
	// because its venue route is not tradable (Kalshi maintenance-only).
	RouteUnavailable bool
	// InputUnavailable marks an account excluded from this cycle because its
	// lots could not be loaded or validated, or its book targets could not be
	// built. It is neither sent to the strategy nor treated as flat.
	InputUnavailable bool
	// VenueBooksUnavailable marks an account whose venue capture failed as a
	// whole this cycle; the strategy is not called for it.
	VenueBooksUnavailable bool
	// NotRun marks an account that never ran because the cycle deadline had
	// already passed when its turn came.
	NotRun bool
	// StrategyTimedOut marks an account whose own strategy call budget expired.
	StrategyTimedOut bool
	// LeaderGated counts the BUY predictions held back this cycle because the
	// group leader's matching prediction was absent or ambiguous.
	LeaderGated int
	// FailureStage names where a failed account stopped (FailureStage*).
	FailureStage           string
	EntrySubmissionEnabled bool
	EntryBlockReason       string
	Request                domain.StrategyDecisionRequest
	Response               domain.StrategyDecisionResponse
	Intents                []IntentResult
	Error                  error
}

// RecoveryResult describes the durable deliveries resumed before a cycle.
type RecoveryResult struct {
	Intents []IntentResult
	// Rejected and Unknown count deliveries that completed as FAILED or
	// UNKNOWN. Both are terminal (order reconciliation owns UNKNOWN), so they
	// are reported but never stop the cycle.
	Rejected int
	Unknown  int
	// BusinessErr joins the errors of those rejected and unknown deliveries.
	BusinessErr error
}

// RunResult 表示后端使用的 RunResult 类型。
type RunResult struct {
	DecisionAt time.Time
	// PredictionSnapshotID is the local predsnap-unavailable-* identity when
	// the prediction source was unavailable.
	PredictionSnapshotID        string
	PredictionSourceUnavailable bool
	// DegradedVenues lists, in order, the venues whose whole book capture
	// failed this cycle.
	DegradedVenues []domain.MarketSource
	// VenueElapsed is how long each venue lane took; lanes run in parallel.
	VenueElapsed map[domain.MarketSource]time.Duration
	Recovery     RecoveryResult
	Runs         []BindingRunResult
}

// New 校验依赖和配置后创建当前服务实例。
func New(params Params) (*Service, error) {
	if params.PredictionSource == nil || params.PositionSource == nil || params.OrderBookSource == nil ||
		params.SnapshotRecorder == nil || params.Strategy == nil || params.Recorder == nil {
		return nil, fmt.Errorf("prediction, position, orderbook, snapshot recorder, strategy, and decision recorder dependencies are required")
	}
	if params.SubmitEnabled && params.Executor == nil {
		return nil, fmt.Errorf("order executor is required when decision-cycle submission is enabled")
	}
	if params.SubmitEnabled && !params.RequireCompleteModelCoverage {
		return nil, fmt.Errorf("complete prediction-model coverage is required when decision-cycle submission is enabled")
	}
	params.Venue = strings.ToLower(strings.TrimSpace(params.Venue))
	bindings, err := normalizeBindings(params.Bindings)
	if err != nil {
		return nil, err
	}
	if err := resolvePredictionSourceModes(bindings, params.PredictionSourceModes); err != nil {
		return nil, err
	}
	disabledAccounts, disabledAccountSet, err := normalizeBoundAccounts(
		bindings, params.SubmissionDisabledAccounts, "submission-disabled",
	)
	if err != nil {
		return nil, err
	}
	entryDisabledAccounts, entryDisabledAccountSet, err := normalizeBoundAccounts(
		bindings, params.EntryDisabledAccounts, "entry-disabled",
	)
	if err != nil {
		return nil, err
	}
	strategyDisabledAccounts, strategyDisabledAccountSet, err := normalizeBoundAccounts(
		bindings, params.StrategyDisabledAccounts, "strategy-disabled",
	)
	if err != nil {
		return nil, err
	}
	activeBindings := filterSubmissionEnabledBindings(bindings, disabledAccountSet)
	if len(activeBindings) == 0 {
		return nil, fmt.Errorf("submission-disabled accounts cannot exclude every decision binding")
	}
	entryEnabledBindings := filterSubmissionEnabledBindings(activeBindings, entryDisabledAccountSet)
	entryDisabledBindings := filterEntryDisabledBindings(activeBindings, entryDisabledAccountSet)
	if len(entryEnabledBindings)+len(entryDisabledBindings) != len(activeBindings) {
		return nil, fmt.Errorf("entry-disabled accounts do not partition every active decision binding")
	}
	strategyBindings := filterSubmissionEnabledBindings(activeBindings, strategyDisabledAccountSet)
	if len(strategyBindings) == 0 {
		return nil, fmt.Errorf("strategy-disabled accounts cannot exclude every active decision binding")
	}
	strategyEntryEnabledBindings := filterSubmissionEnabledBindings(entryEnabledBindings, strategyDisabledAccountSet)
	leaders := groupLeaders(activeBindings)
	selectionBindings := append([]domain.StrategyExecutionBinding(nil), strategyEntryEnabledBindings...)
	for _, binding := range strategyEntryEnabledBindings {
		if leader, follower := leaders[binding.ExecutionAccountID]; follower {
			// A sell-only or paused leader still gates its followers, so its
			// model must be selected even though it may not buy.
			selectionBindings = append(selectionBindings, leader)
		}
	}
	if params.Venue == "" {
		return nil, fmt.Errorf("execution venue is required")
	}
	if params.PredictionLookback == 0 {
		params.PredictionLookback = 3 * time.Hour
	}
	if params.PredictionLookback < decisionInterval {
		return nil, fmt.Errorf("prediction lookback must be at least %s", decisionInterval)
	}
	if params.DeliveryStaleAge == 0 {
		params.DeliveryStaleAge = defaultDeliveryStaleAge
	}
	if params.DeliveryStaleAge <= 0 || params.DeliveryStaleAge > 24*time.Hour {
		return nil, fmt.Errorf("decision intent delivery stale age must be positive and at most 24h")
	}
	if params.DeliveryConcurrency < 0 || params.DeliveryConcurrency > maxDeliveryConcurrency {
		return nil, fmt.Errorf("decision intent delivery concurrency must be between 0 and %d", maxDeliveryConcurrency)
	}
	if params.Now == nil {
		params.Now = time.Now
	}
	if params.Logger == nil {
		params.Logger = slog.Default()
	}
	if params.StrategyTimeout < 0 || params.PredictionTimeout < 0 {
		return nil, fmt.Errorf("strategy and prediction call timeouts must not be negative")
	}
	if params.StrategyTimeout == 0 {
		params.StrategyTimeout = defaultStrategyTimeout
	}
	if params.PredictionTimeout == 0 {
		params.PredictionTimeout = defaultPredictionTimeout
	}
	return &Service{
		predictionSource:                 params.PredictionSource,
		positionSource:                   params.PositionSource,
		orderBookSource:                  params.OrderBookSource,
		snapshotRecorder:                 params.SnapshotRecorder,
		strategy:                         params.Strategy,
		recorder:                         params.Recorder,
		executor:                         params.Executor,
		accountGate:                      params.AccountGate,
		submissionPolicy:                 params.SubmissionPolicy,
		submitEnabled:                    params.SubmitEnabled,
		submissionDisabledAccounts:       disabledAccounts,
		submissionDisabledAccountSet:     disabledAccountSet,
		entrySubmissionDisabled:          params.EntrySubmissionDisabled,
		entryDisabledAccounts:            entryDisabledAccounts,
		entryDisabledAccountSet:          entryDisabledAccountSet,
		strategyDisabledAccounts:         strategyDisabledAccounts,
		strategyDisabledAccountSet:       strategyDisabledAccountSet,
		routeInputPolicy:                 params.RouteInputPolicy,
		requireCompleteModelCoverage:     params.RequireCompleteModelCoverage,
		bindings:                         bindings,
		selectionBindings:                selectionBindings,
		activeBindings:                   activeBindings,
		strategyBindings:                 strategyBindings,
		strategyEntryEnabledBindings:     strategyEntryEnabledBindings,
		leaders:                          leaders,
		predictionModels:                 configuredPredictionModels(selectionBindings),
		entryEnabledBindings:             entryEnabledBindings,
		activeExecutionAccountIDs:        executionAccountIDs(activeBindings),
		entryEnabledExecutionAccountIDs:  executionAccountIDs(entryEnabledBindings),
		entryDisabledExecutionAccountIDs: executionAccountIDs(entryDisabledBindings),
		venue:                            params.Venue,
		predictionLookback:               params.PredictionLookback,
		deliveryStaleAge:                 params.DeliveryStaleAge,
		deliveryConcurrency:              params.DeliveryConcurrency,
		now:                              params.Now,
		logger:                           params.Logger,
		notSubmittedReporter:             params.NotSubmittedReporter,
		strategyTimeout:                  params.StrategyTimeout,
		predictionTimeout:                params.PredictionTimeout,
	}, nil
}

// Run 为每个未隔离的账户冻结决策输入、调用策略并提交订单。
//
// Shared work runs first and in order: durable delivery recovery, the
// prediction snapshot, every account's lots and the cross-account token
// identity check. Then the Polymarket and Kalshi accounts run as two parallel
// lanes; inside a lane accounts run one after another in configuration order.
// Each account captures its own books (its predictions plus its lots) right
// before its strategy call and freezes them as its own snapshot batch; a
// replay of the boundary reuses the account's frozen input instead.
//
// Failures are scoped to what they affect. A broken account (lots, book
// targets, its capture or its snapshot batch) is excluded on its own; a venue
// capture that fails as a whole keeps only that account out of the strategy;
// one strategy call that exceeds its budget fails only its account; an
// unavailable prediction source makes the cycle exit-only. Shared dependencies
// (recovery infrastructure, a malformed prediction snapshot, the cycle
// deadline) still fail the whole cycle. The returned error joins every
// problem, so a partly failed cycle is never reported as healthy.
func (service *Service) Run(ctx context.Context, decisionAt time.Time) (RunResult, error) {
	decisionAt = decisionAt.UTC()
	if decisionAt.IsZero() || decisionAt.Unix()%int64(decisionInterval/time.Second) != 0 {
		return RunResult{}, ErrInvalidBoundary
	}
	result := RunResult{DecisionAt: decisionAt}
	recovery, err := service.recoverPending(ctx)
	result.Recovery = recovery
	if err != nil {
		return result, fmt.Errorf("recover pending strategy intents: %w", err)
	}
	runErrors := make([]error, 0)
	if recovery.BusinessErr != nil {
		runErrors = append(runErrors, fmt.Errorf("recover pending strategy intents: %w", recovery.BusinessErr))
	}
	predictions, err := service.loadPredictions(ctx, decisionAt)
	if err != nil {
		return result, err
	}
	predictionUnavailable := predictions.unavailable != nil
	result.PredictionSnapshotID = predictions.snapshotID
	result.PredictionSourceUnavailable = predictionUnavailable
	if predictionUnavailable {
		runErrors = append(runErrors, predictions.unavailable)
	}
	routedAccounts := service.routedAccounts()
	inputs, err := service.prepareAccountInputs(ctx, decisionAt, routedAccounts, predictions)
	if err != nil {
		return result, err
	}
	if err := service.excludeTargetConflicts(predictions.selected, routedAccounts, inputs); err != nil {
		return result, err
	}
	cycle := accountCycle{
		decisionAt: decisionAt, predictions: predictions, predictionUnavailable: predictionUnavailable,
		routedAccounts: routedAccounts, inputs: inputs,
	}
	runs := make([]BindingRunResult, len(service.bindings))
	accountErrors := make([]error, len(service.bindings))
	lanes := service.venueLanes()
	laneElapsed := make([]time.Duration, len(lanes))
	var wg sync.WaitGroup
	for laneIndex, lane := range lanes {
		wg.Add(1)
		// Each lane writes only its own result slots, so no lock is needed;
		// accounts never repeat across lanes.
		go func(laneIndex int, lane venueLane) {
			defer wg.Done()
			startedAt := time.Now()
			for _, index := range lane.bindingIndexes {
				runs[index], accountErrors[index] = service.runAccount(ctx, cycle, service.bindings[index])
			}
			laneElapsed[laneIndex] = time.Since(startedAt)
		}(laneIndex, lane)
	}
	wg.Wait()
	result.Runs = runs
	result.VenueElapsed = make(map[domain.MarketSource]time.Duration, len(lanes))
	for laneIndex, lane := range lanes {
		result.VenueElapsed[lane.venue] = laneElapsed[laneIndex]
	}
	degradedVenues := make(map[domain.MarketSource]struct{})
	for index, run := range runs {
		if run.VenueBooksUnavailable {
			degradedVenues[service.bindings[index].MarketSource.Normalize()] = struct{}{}
		}
		if accountErrors[index] != nil {
			runErrors = append(runErrors, bindingRunError(service.bindings[index], accountErrors[index]))
		}
	}
	result.DegradedVenues = sortedMarketSources(degradedVenues)
	return result, errors.Join(runErrors...)
}

// accountCycle is the shared, read-only input every account of one cycle
// runs from. Lanes only read it.
type accountCycle struct {
	decisionAt            time.Time
	predictions           cyclePredictions
	predictionUnavailable bool
	routedAccounts        map[string]struct{}
	inputs                map[string]*accountInput
}

// venueLane is one venue's accounts, as indexes into service.bindings in
// configuration order.
type venueLane struct {
	venue          domain.MarketSource
	bindingIndexes []int
}

// venueLanes groups the configured accounts by venue, keeping configuration
// order inside each venue and ordering the lanes by first appearance.
func (service *Service) venueLanes() []venueLane {
	lanes := make([]venueLane, 0, 2)
	position := make(map[domain.MarketSource]int, 2)
	for index, binding := range service.bindings {
		venue := binding.MarketSource.Normalize()
		laneIndex, exists := position[venue]
		if !exists {
			laneIndex = len(lanes)
			position[venue] = laneIndex
			lanes = append(lanes, venueLane{venue: venue})
		}
		lanes[laneIndex].bindingIndexes = append(lanes[laneIndex].bindingIndexes, index)
	}
	return lanes
}

// runAccount runs one account of the cycle: configuration skips, input
// failures, its own book capture and snapshot batch, then the strategy call
// and delivery. The returned error is the account's own failure.
func (service *Service) runAccount(
	ctx context.Context, cycle accountCycle, binding domain.StrategyExecutionBinding,
) (BindingRunResult, error) {
	executionContext := binding.Context()
	if _, disabled := service.submissionDisabledAccountSet[binding.ExecutionAccountID]; disabled {
		return BindingRunResult{
			Context: executionContext, PredictionModelID: binding.PredictionModelID,
			PredictionCount:        len(predictionsForBinding(cycle.predictions.selected, binding)),
			OrderSubmissionEnabled: false, AccountSubmissionDisabled: true,
		}, nil
	}
	if _, disabled := service.strategyDisabledAccountSet[binding.ExecutionAccountID]; disabled {
		// The account stays active for reconciliation and durable delivery,
		// but this cycle sends nothing about it to the strategy.
		return BindingRunResult{
			Context: executionContext, PredictionModelID: binding.PredictionModelID,
			PredictionCount:        len(predictionsForBinding(cycle.predictions.selected, binding)),
			OrderSubmissionEnabled: false, AccountStrategyDisabled: true,
		}, nil
	}
	if _, routed := cycle.routedAccounts[binding.ExecutionAccountID]; !routed {
		// The venue route cannot place orders (Kalshi maintenance-only):
		// reconciliation and recovery go on, but nothing is asked of the
		// strategy for this account in this cycle.
		return BindingRunResult{
			Context: executionContext, PredictionModelID: binding.PredictionModelID,
			PredictionCount:        len(predictionsForBinding(cycle.predictions.selected, binding)),
			OrderSubmissionEnabled: false, RouteUnavailable: true,
		}, nil
	}
	input, prepared := cycle.inputs[binding.ExecutionAccountID]
	if !prepared {
		input = &accountInput{failure: &accountFailure{
			stage: FailureStageInput, err: fmt.Errorf("account input was not prepared"),
		}}
	}
	run := BindingRunResult{
		Context: executionContext, PredictionModelID: binding.PredictionModelID,
		PredictionCount: len(input.predictions), PositionCount: len(input.positions),
		LeaderGated:            input.leaderGated,
		OrderSubmissionEnabled: service.submitEnabled,
	}
	fail := func(stage string, err error) (BindingRunResult, error) {
		run.FailureStage = stage
		run.Error = err
		return run, err
	}
	switch {
	case input.failure != nil:
		// A broken account is excluded, never treated as flat: no strategy
		// call, no BUY and no SELL until its data is consistent again.
		run.InputUnavailable = true
		return fail(input.failure.stage,
			fmt.Errorf("account input unavailable (%s): %w", input.failure.stage, input.failure.err))
	case ctx.Err() != nil:
		run.NotRun = true
		return fail(FailureStageCycleDeadline, fmt.Errorf("decision cycle ended before this account ran: %w", ctx.Err()))
	}
	params := runBindingParams{
		decisionAt: cycle.decisionAt, predictionSnapshotID: cycle.predictions.snapshotID, binding: executionContext,
		predictions: input.predictions, positions: input.positions, submitEnabled: service.submitEnabled,
	}
	predictionUnavailable := cycle.predictionUnavailable
	stored, found, err := service.recorder.FindInput(ctx, cycleID(executionContext, cycle.decisionAt))
	if err != nil {
		return fail(FailureStageInput, fmt.Errorf("find stored strategy input: %w", err))
	}
	if found {
		// A replay of this boundary: the first frozen input, including its
		// books, wins. Nothing is captured again, so a replay can never see
		// different market data or predictions than the first attempt.
		service.log().Info("decision cycle reuses stored strategy input",
			"decision_at", cycle.decisionAt, "execution_account_id", binding.ExecutionAccountID,
			"cycle_id", stored.CycleID, "input_id", stored.InputID)
		params.storedRequest = &stored
		run.PredictionCount, run.PositionCount = len(stored.Predictions), len(stored.Positions)
		// An input frozen while the prediction source was down stays exit-only
		// with the same reason, so its stored output replays unchanged.
		predictionUnavailable = stored.PredictionSnapshotID == unavailablePredictionSnapshotID(cycle.decisionAt)
	} else {
		books, captureErr := service.captureAccountBooks(ctx, cycle, binding, input.targets)
		if captureErr != nil {
			return fail(FailureStageOrderBooks, captureErr)
		}
		if venueCaptureFailed(books) {
			run.VenueBooksUnavailable = true
			return fail(FailureStageOrderBooks,
				fmt.Errorf("%s orderbooks unavailable this cycle", binding.MarketSource.Normalize()))
		}
		bindingBooks, selectErr := booksForTargets(input.targets, books)
		if selectErr != nil {
			return fail(FailureStageOrderBooks, selectErr)
		}
		params.books = bindingBooks
	}
	accountEntryDisabled := service.accountEntryDisabled(binding)
	// Coverage is about the model delivering results, so predictions held by
	// the leader gate still count: waiting for the leader is not a coverage
	// incident. The same count is used on a replay of a stored input so the
	// replayed entry policy matches the first attempt.
	var bindingCoverageErr error
	if service.requireCompleteModelCoverage && len(input.predictions)+input.leaderGated == 0 {
		bindingCoverageErr = fmt.Errorf(
			"prediction snapshot has no fresh result for configured model %q", binding.PredictionModelID,
		)
	}
	params.allowEntries = !predictionUnavailable && bindingCoverageErr == nil && !accountEntryDisabled
	params.entryBlockReason = entryBlockReason(predictionUnavailable, bindingCoverageErr, accountEntryDisabled)
	result, runErr := service.runBinding(ctx, params)
	result.PredictionModelID = binding.PredictionModelID
	result.LeaderGated = input.leaderGated
	result.Error = runErr
	return result, runErr
}

// captureAccountBooks captures the books of one account's targets, aligns
// them to the targets and freezes them as the account's snapshot batch of the
// boundary. Any failure belongs to this account only.
func (service *Service) captureAccountBooks(
	ctx context.Context, cycle accountCycle, binding domain.StrategyExecutionBinding, targets []domain.BookTarget,
) ([]domain.OrderBookSnapshot, error) {
	captureStartedAt := time.Now()
	books, err := service.orderBookSource.Capture(ctx, cycle.decisionAt, targets)
	if err != nil {
		return nil, wrapError("capture orderbooks", err)
	}
	captureElapsed := time.Since(captureStartedAt)
	books, err = alignBooks(targets, books, service.now().UTC())
	if err != nil {
		return nil, err
	}
	batch, err := domain.NewOrderBookSnapshotBatch(
		cycle.decisionAt, binding.ExecutionAccountID, cycle.predictions.snapshotID, len(targets), books,
	)
	if err != nil {
		return nil, fmt.Errorf("build account orderbook snapshot batch: %w", err)
	}
	persistStartedAt := time.Now()
	storedBatch, created, err := service.snapshotRecorder.ClaimBatch(ctx, batch)
	if err != nil {
		return nil, fmt.Errorf("claim orderbook snapshot batch of %s for decision_at %s: %w",
			binding.ExecutionAccountID, cycle.decisionAt.Format(time.RFC3339), err)
	}
	if !sameClaimedOrderBookSnapshotBatch(storedBatch, batch) {
		return nil, fmt.Errorf("claimed orderbook snapshot batch identity is invalid")
	}
	service.log().Info("Account orderbook snapshot batch persisted",
		"decision_at", cycle.decisionAt,
		"execution_account_id", batch.ExecutionAccountID,
		"prediction_snapshot_id", batch.PredictionSnapshotID,
		"snapshot_set_id", batch.SnapshotSetID,
		"snapshot_count", batch.SnapshotCount,
		"ok_count", batch.OKCount,
		"empty_count", batch.EmptyCount,
		"missing_count", batch.MissingCount,
		"error_count", batch.ErrorCount,
		"created", created,
		"capture_elapsed_ms", captureElapsed.Milliseconds(),
		"elapsed_ms", time.Since(persistStartedAt).Milliseconds(),
	)
	return books, nil
}

// bindingRunError names the account so a partly failed cycle says which
// accounts failed.
func bindingRunError(binding domain.StrategyExecutionBinding, err error) error {
	return fmt.Errorf("run %s/%s on %s: %w", binding.ModelID, binding.StrategyID, binding.ExecutionAccountID, err)
}

// accountEntryDisabled reports whether the account may only exit this cycle
// by configuration (global or per-account sell-only).
func (service *Service) accountEntryDisabled(binding domain.StrategyExecutionBinding) bool {
	_, disabled := service.entryDisabledAccountSet[binding.ExecutionAccountID]
	return disabled || service.entrySubmissionDisabled
}

func sameClaimedOrderBookSnapshotBatch(left, right domain.OrderBookSnapshotBatch) bool {
	return left.DecisionAt.Equal(right.DecisionAt) && left.ExecutionAccountID == right.ExecutionAccountID &&
		left.PredictionSnapshotID == right.PredictionSnapshotID && left.SnapshotSetID == right.SnapshotSetID &&
		left.TargetCount == right.TargetCount && left.SnapshotCount == right.SnapshotCount &&
		left.OKCount == right.OKCount && left.EmptyCount == right.EmptyCount &&
		left.MissingCount == right.MissingCount && left.ErrorCount == right.ErrorCount
}

// routedAccounts returns the accounts whose venue route can place orders this
// cycle. Without a policy every account is routed.
func (service *Service) routedAccounts() map[string]struct{} {
	accounts := make(map[string]struct{}, len(service.bindings))
	for _, binding := range service.bindings {
		if service.routeInputPolicy == nil || service.routeInputPolicy.StrategyInputEnabled(binding) {
			accounts[binding.ExecutionAccountID] = struct{}{}
		}
	}
	return accounts
}

// entrySources returns the venues traded by at least one routed account that
// is sent to the strategy and may buy.
func (service *Service) entrySources(routedAccounts map[string]struct{}) map[domain.MarketSource]struct{} {
	sources := make(map[domain.MarketSource]struct{}, 2)
	for _, binding := range service.strategyEntryEnabledBindings {
		if _, routed := routedAccounts[binding.ExecutionAccountID]; routed {
			sources[binding.MarketSource.Normalize()] = struct{}{}
		}
	}
	return sources
}

// predictionsForSources keeps the predictions of the given venues. It never
// mutates the caller's slice.
func predictionsForSources(predictions []domain.Prediction, sources map[domain.MarketSource]struct{}) []domain.Prediction {
	kept := make([]domain.Prediction, 0, len(predictions))
	for _, prediction := range predictions {
		if _, wanted := sources[prediction.MarketSource.Normalize()]; wanted {
			kept = append(kept, prediction)
		}
	}
	return kept
}

// wrapError 为 Error 包装操作上下文。
func wrapError(operation string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", operation, err)
}

// entryBlockReason picks why BUY intents are blocked, in priority order:
// configured sell-only, unavailable prediction source, incomplete coverage.
func entryBlockReason(predictionUnavailable bool, coverageErr error, entrySubmissionDisabled bool) string {
	if entrySubmissionDisabled {
		return domain.StrategyEntryBlockSubmissionDisabled
	}
	if predictionUnavailable {
		return domain.StrategyEntryBlockPredictionSourceUnavailable
	}
	if coverageErr == nil {
		return ""
	}
	return domain.StrategyEntryBlockIncompleteModelCoverage
}

// runBindingParams 收拢单个模型策略绑定执行一次决策所需的冻结输入。
type runBindingParams struct {
	decisionAt           time.Time
	predictionSnapshotID string
	binding              domain.StrategyExecutionContext
	predictions          []domain.Prediction
	positions            []domain.StrategyPositionLot
	books                []domain.OrderBookSnapshot
	allowEntries         bool
	entryBlockReason     string
	submitEnabled        bool
	// storedRequest, when set, is the input already frozen for this cycle; it
	// is replayed as is instead of building a new one.
	storedRequest *domain.StrategyDecisionRequest
}

// runBinding 为单个绑定冻结输入、调用策略、持久化输出并提交订单意图。
func (service *Service) runBinding(ctx context.Context, params runBindingParams) (BindingRunResult, error) {
	var request domain.StrategyDecisionRequest
	var err error
	if params.storedRequest != nil {
		request = *params.storedRequest
	} else {
		request, err = (domain.StrategyDecisionRequestParams{
			CycleID:              cycleID(params.binding, params.decisionAt),
			Context:              params.binding,
			DecisionAt:           params.decisionAt,
			GeneratedAt:          service.now().UTC(),
			PredictionSnapshotID: params.predictionSnapshotID,
			Predictions:          params.predictions,
			Positions:            params.positions,
			OrderBooks:           params.books,
		}).Build()
	}
	run := BindingRunResult{
		Context: params.binding, PredictionCount: len(request.Predictions), PositionCount: len(request.Positions),
		OrderSubmissionEnabled: params.submitEnabled,
		EntrySubmissionEnabled: params.allowEntries, EntryBlockReason: params.entryBlockReason, Request: request,
	}
	if err != nil {
		run.FailureStage = FailureStageInput
		return run, err
	}
	proposedCycleID := cycleID(params.binding, params.decisionAt)
	request, created, err := service.recorder.ClaimInput(ctx, request)
	run.Request = request
	if err != nil {
		run.FailureStage = FailureStageInput
		return run, fmt.Errorf("record strategy input: %w", err)
	}
	if err := validateClaimedInput(request, proposedCycleID, params.binding, params.decisionAt); err != nil {
		run.FailureStage = FailureStageInput
		return run, err
	}
	// A follower with no result and one held for its leader both send
	// zero predictions. Their coverage policies differ. Do not regenerate
	// a completed output on replay based on the new coverage state.
	// Recovery handles committed intents; unfinished exits still run below.
	if _, follower := service.leaders[params.binding.ExecutionAccountID]; follower && !created &&
		len(request.Predictions) == 0 && len(params.predictions) == 0 &&
		request.PredictionSnapshotID != unavailablePredictionSnapshotID(params.decisionAt) {
		done, err := service.recorder.HasOutput(ctx, request.CycleID, request.InputID)
		if err != nil {
			run.FailureStage = FailureStageInput
			return run, fmt.Errorf("check frozen empty follower output: %w", err)
		}
		if done {
			run.EntrySubmissionEnabled = false
			run.NotRun = true
			return run, nil
		}
	}
	// A frozen input is immutable, but it is not an entry authorization.
	// Compare the final claim against this cycle's account- and leader-filtered
	// predictions. Run/generation are absent on the strategy wire, so use the
	// exact upstream prediction identity, never model name alone.
	// An empty frozen request must not be upgraded when results arrive late.
	// A boundary already blocked by an outage keeps its original exit policy.
	if (params.allowEntries || len(request.Predictions) > 0) && !sameAdmittedPredictions(request.Predictions, params.predictions) {
		params.allowEntries = false
		if params.entryBlockReason == "" {
			params.entryBlockReason = domain.StrategyEntryBlockIncompleteModelCoverage
		}
		run.EntrySubmissionEnabled, run.EntryBlockReason = false, params.entryBlockReason
		done, err := service.recorder.HasOutput(ctx, request.CycleID, request.InputID)
		if err != nil {
			run.FailureStage = FailureStageInput
			return run, fmt.Errorf("check frozen strategy output: %w", err)
		}
		service.log().Warn("frozen strategy predictions no longer admitted", "cycle_id", request.CycleID, "output_recorded", done)
		if done || len(request.Positions) == 0 {
			// Already recorded intents were handled by recovery. Never re-run
			// a mismatched BUY-only request or replace a finalized output.
			run.NotRun = true
			return run, nil
		}
		// An unfinished request with lots still evaluates exits. The existing
		// entry policy suppresses every BUY before any intent can be recorded.
	}
	// The strategy call has its own budget, capped by the cycle's remaining
	// time: a stuck call fails this account, not the accounts after it.
	decideContext, cancel := withOptionalTimeout(ctx, service.strategyTimeout)
	decideStartedAt := time.Now()
	response, err := service.strategy.Decide(decideContext, request)
	cancel()
	service.log().Info("strategy decision call finished",
		"execution_account_id", params.binding.ExecutionAccountID, "strategy_id", params.binding.StrategyID,
		"cycle_id", request.CycleID, "strategy_elapsed_ms", time.Since(decideStartedAt).Milliseconds(),
		"failed", err != nil)
	if err != nil {
		run.Response = response
		run.FailureStage = FailureStageStrategy
		run.StrategyTimedOut = ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded)
		return run, fmt.Errorf("request strategy decision: %w", err)
	}
	// EntryPolicy is a Go-owned additive audit field. Keep it absent during a
	// normal cycle so replay of pre-upgrade v1 output stays byte-compatible;
	// overwrite any untrusted Python value in both modes.
	response.EntryPolicy = nil
	if !params.allowEntries {
		response.EntryPolicy = &domain.StrategyEntryPolicy{
			Enabled: false, BlockReason: params.entryBlockReason,
		}
	}
	run.Response = response
	if response.DecidedAt.After(service.now().UTC()) {
		run.FailureStage = FailureStageOutput
		return run, fmt.Errorf("%w: decided_at must not be in the future", ErrInvalidStrategy)
	}
	intents, err := validateResponseWithEntryPolicy(request, response, service.venue, params.allowEntries, params.entryBlockReason)
	if err != nil {
		// The strategy may already have occupied the markets of every SUBMIT in
		// a response we refuse as a whole; tell it none of them was placed.
		service.reportNotSubmitted(ctx, params.binding, submitEvaluations(response), "STRATEGY_RESPONSE_REJECTED", err.Error())
		run.FailureStage = FailureStageOutput
		return run, err
	}
	if !params.allowEntries {
		service.reportNotSubmitted(ctx, params.binding, submitEvaluations(response), "ENTRY_BLOCKED", params.entryBlockReason)
	}
	deliverableIntents, venueDryRunIntents := service.submissionIntents(intents)
	response, _, err = service.recorder.ClaimOutput(ctx, response, deliverableIntents, params.submitEnabled)
	run.Response = response
	if err != nil {
		run.FailureStage = FailureStageOutput
		return run, fmt.Errorf("record strategy output: %w", err)
	}
	intents, err = validateResponseWithEntryPolicy(request, response, service.venue, params.allowEntries, params.entryBlockReason)
	if err != nil {
		run.FailureStage = FailureStageOutput
		return run, fmt.Errorf("validate recorded strategy output: %w", err)
	}
	_, venueDryRunIntents = service.submissionIntents(intents)
	if !params.submitEnabled {
		service.reportNotSubmitted(ctx, params.binding, buyIntentDecisions(intents), "ORDER_SUBMISSION_DISABLED", "decision-cycle order submission is disabled")
		run.Intents = make([]IntentResult, 0, len(intents))
		for _, intent := range intents {
			run.Intents = append(run.Intents, IntentResult{Intent: intent, SubmissionDisabled: true})
		}
		return run, nil
	}
	service.reportNotSubmitted(ctx, params.binding, buyIntentDecisions(venueDryRunIntents), "VENUE_SUBMISSION_DISABLED", "venue route does not accept submissions")
	accountDelivery, claimErr := service.deliverPendingForAccount(
		ctx, params.binding.ExecutionAccountID, response.CycleID, "",
	)
	delivered := accountDelivery.intents
	deliveryErr := errors.Join(errors.Join(accountDelivery.errors...), claimErr)
	deliveryByID := make(map[string]IntentResult, len(delivered))
	for _, result := range delivered {
		deliveryByID[result.Intent.ClientOrderID] = result
	}
	if deliveryErr != nil {
		run.FailureStage = FailureStageDelivery
	}
	storedDeliveries, listErr := service.recorder.ListIntents(ctx, response.CycleID)
	if listErr != nil {
		run.FailureStage = FailureStageDelivery
		return run, errors.Join(deliveryErr, fmt.Errorf("list strategy intent deliveries: %w", listErr))
	}
	run.Intents = make([]IntentResult, 0, len(storedDeliveries)+len(venueDryRunIntents))
	for _, intent := range venueDryRunIntents {
		run.Intents = append(run.Intents, IntentResult{Intent: intent, SubmissionDisabled: true})
	}
	for _, delivery := range storedDeliveries {
		if result, exists := deliveryByID[delivery.ClientOrderID]; exists {
			run.Intents = append(run.Intents, result)
			continue
		}
		run.Intents = append(run.Intents, IntentResult{
			Intent: delivery.Intent, DeliveryStatus: delivery.Status, DeliveryAttempt: delivery.Attempt,
			Result: port.OrderSubmitResult{Order: domain.Order{ID: delivery.OrderID, Status: delivery.OrderStatus}},
		})
	}
	return run, deliveryErr
}

// reportNotSubmitted is best effort: a failure is logged by the reporter and
// never changes the cycle outcome.
func (service *Service) reportNotSubmitted(
	ctx context.Context,
	execution domain.StrategyExecutionContext,
	decisions []domain.StrategyUndeliveredDecision,
	failureCode, failureReason string,
) {
	if service.notSubmittedReporter == nil || len(decisions) == 0 {
		return
	}
	service.notSubmittedReporter.ReportNotSubmitted(ctx, execution, decisions, failureCode, failureReason)
}

// submitEvaluations lists the SUBMIT decisions of a strategy response.
func submitEvaluations(response domain.StrategyDecisionResponse) []domain.StrategyUndeliveredDecision {
	decisions := make([]domain.StrategyUndeliveredDecision, 0)
	for _, evaluation := range response.Evaluations {
		if evaluation.Action != domain.StrategyActionSubmit || strings.TrimSpace(evaluation.DecisionID) == "" {
			continue
		}
		decisions = append(decisions, domain.StrategyUndeliveredDecision{
			DecisionID: strings.TrimSpace(evaluation.DecisionID), ConditionID: evaluation.ConditionID, TokenID: evaluation.TokenID,
		})
	}
	return decisions
}

// buyIntentDecisions lists the entry decisions behind intents that were not
// queued for delivery.
func buyIntentDecisions(intents []domain.OrderIntent) []domain.StrategyUndeliveredDecision {
	decisions := make([]domain.StrategyUndeliveredDecision, 0, len(intents))
	for _, intent := range intents {
		if intent.Side != domain.SideBuy || strings.TrimSpace(intent.SignalID) == "" {
			continue
		}
		decisions = append(decisions, domain.StrategyUndeliveredDecision{
			DecisionID: strings.TrimSpace(intent.SignalID), ConditionID: intent.ConditionID, TokenID: intent.TokenID,
		})
	}
	return decisions
}

// submissionIntents keeps the current Polymarket execution/reconciliation
// pipeline isolated from Kalshi. Kalshi intents are fully validated and
// exposed as dry-run results, but are not inserted into the durable delivery
// queue until a venue-specific executor, fills, positions, and reconciliation
// path are composed.
func (service *Service) submissionIntents(intents []domain.OrderIntent) (deliverable, venueDryRun []domain.OrderIntent) {
	for _, intent := range intents {
		enabled := intent.MarketSource.Normalize() == domain.MarketSourcePolymarket
		if service.submissionPolicy != nil {
			enabled = service.submissionPolicy.Enabled(intent)
		}
		if enabled {
			deliverable = append(deliverable, intent)
			continue
		}
		venueDryRun = append(venueDryRun, intent)
	}
	return deliverable, venueDryRun
}

// RecoverPending safely resumes durable strategy intents from an earlier
// process. It is a no-op while the independent submission gate is disabled.
// SUBMITTING claims are retried only after a bounded lease and always through
// execution.Submit's stable client_order_id lookup.
//
// Only infrastructure failures are returned. Deliveries that completed as
// FAILED (rejected) or UNKNOWN are terminal and owned by order reconciliation;
// they are counted in the RecoveryResult that Run reports, never returned here.
func (service *Service) RecoverPending(ctx context.Context) error {
	_, err := service.recoverPending(ctx)
	return err
}

func (service *Service) recoverPending(ctx context.Context) (RecoveryResult, error) {
	if !service.submitEnabled {
		return RecoveryResult{}, nil
	}
	if err := service.guardDisabledAccountRecovery(ctx); err != nil {
		return RecoveryResult{}, err
	}
	return service.recoverDeliveries(ctx, service.now().UTC().Add(-service.deliveryStaleAge))
}

// RecoverStartup takes ownership of every durable claim left by the previous
// process before a new schedule is published. A single systemd instance is the
// supported deployment model; future active-active operation must add an
// explicit database owner lease before using this eager startup takeover.
//
// Like RecoverPending it fails only on infrastructure errors; rejected and
// UNKNOWN deliveries are logged and do not stop startup.
func (service *Service) RecoverStartup(ctx context.Context) error {
	if !service.submitEnabled {
		return nil
	}
	if err := service.guardDisabledAccountRecovery(ctx); err != nil {
		return err
	}
	recovery, err := service.recoverDeliveries(ctx, service.now().UTC())
	if err != nil {
		return err
	}
	if recovery.BusinessErr != nil {
		service.log().Warn("startup recovery completed rejected or unknown strategy intents",
			"rejected", recovery.Rejected, "unknown", recovery.Unknown, "error", recovery.BusinessErr)
	}
	return nil
}

func (service *Service) guardDisabledAccountRecovery(ctx context.Context) error {
	if len(service.submissionDisabledAccounts) == 0 {
		return nil
	}
	count, err := service.recorder.CountUnresolvedIntentsForAccounts(ctx, service.submissionDisabledAccounts)
	if err != nil {
		return fmt.Errorf("check quarantined strategy intents: %w", err)
	}
	if count != 0 {
		return fmt.Errorf(
			"automatic submission is disabled for %d account(s), but %d unresolved intent(s) require operator disposition",
			len(service.submissionDisabledAccounts), count,
		)
	}
	return nil
}

// recoverDeliveries requeues stale claims and delivers every pending intent.
// The returned error holds only failures that leave work unfinished: a
// requeue, lock or claim failure, or a delivery without a durable terminal
// state (no order id, completion write failed). FAILED and UNKNOWN deliveries
// are terminal and go to RecoveryResult.BusinessErr instead.
func (service *Service) recoverDeliveries(ctx context.Context, cutoff time.Time) (RecoveryResult, error) {
	for _, cohort := range service.deliveryCohorts() {
		for {
			requeued, err := service.recorder.RequeueStaleSubmitting(
				ctx, cohort.executionAccountIDs, cutoff, cohort.side, defaultDeliveryBatch,
			)
			if err != nil {
				return RecoveryResult{}, fmt.Errorf("requeue stale strategy intents: %w", err)
			}
			if requeued < defaultDeliveryBatch {
				break
			}
		}
	}
	results, claimErr := service.deliverPendingResults(ctx, "")
	recovery := RecoveryResult{Intents: results}
	blocking := make([]error, 0)
	business := make([]error, 0)
	for _, result := range results {
		if result.Error == nil {
			continue
		}
		err := fmt.Errorf("submit %s: %w", result.Intent.ClientOrderID, result.Error)
		if !deliveryBlocksRecovery(result) {
			if result.DeliveryStatus == domain.DecisionIntentFailed {
				recovery.Rejected++
			} else {
				recovery.Unknown++
			}
			business = append(business, err)
			continue
		}
		blocking = append(blocking, err)
	}
	recovery.BusinessErr = errors.Join(business...)
	return recovery, errors.Join(errors.Join(blocking...), claimErr)
}

// deliveryBlocksRecovery reports whether a failed delivery is unfinished
// work. A delivery completed as FAILED or UNKNOWN is terminal: it is never
// reclaimed, so it cannot be resubmitted, and stopping the cycle protects
// nothing.
func deliveryBlocksRecovery(result IntentResult) bool {
	return result.Error != nil &&
		result.DeliveryStatus != domain.DecisionIntentFailed &&
		result.DeliveryStatus != domain.DecisionIntentUnknown
}

// deliverPending delivers pending intents and returns every delivery error
// joined with any lock or claim failure.
func (service *Service) deliverPending(ctx context.Context, cycleID string) ([]IntentResult, error) {
	results, claimErr := service.deliverPendingResults(ctx, cycleID)
	deliveryErrors := make([]error, 0)
	for _, result := range results {
		if result.Error != nil {
			deliveryErrors = append(deliveryErrors, fmt.Errorf("submit %s: %w", result.Intent.ClientOrderID, result.Error))
		}
	}
	return results, errors.Join(errors.Join(deliveryErrors...), claimErr)
}

// deliverPendingResults delivers every pending intent of the active accounts.
// Per-delivery errors stay on the results; the returned error is only a lock
// or claim failure, which stops at that account.
func (service *Service) deliverPendingResults(ctx context.Context, cycleID string) ([]IntentResult, error) {
	results := make([]IntentResult, 0)
	for _, cohort := range service.deliveryCohorts() {
		for _, accountID := range cohort.executionAccountIDs {
			accountResult, err := service.deliverPendingForAccount(ctx, accountID, cycleID, cohort.side)
			results = append(results, accountResult.intents...)
			if err != nil {
				return results, err
			}
		}
	}
	return results, nil
}

type accountDeliveryResult struct {
	intents []IntentResult
	errors  []error
}

func (service *Service) deliverPendingForAccount(
	ctx context.Context,
	executionAccountID, cycleID string,
	side domain.Side,
) (accountDeliveryResult, error) {
	result := accountDeliveryResult{}
	if service.accountGate != nil {
		release, err := service.accountGate.AcquireExecutionAccount(ctx, executionAccountID)
		if err != nil {
			return result, fmt.Errorf("acquire execution account %q for strategy delivery: %w", executionAccountID, err)
		}
		defer release()
	}
	for {
		deliveries, err := service.recorder.ClaimPendingIntents(
			ctx, []string{executionAccountID}, cycleID, side, defaultDeliveryBatch,
		)
		if err != nil {
			return result, fmt.Errorf("claim strategy intents for execution account %q: %w", executionAccountID, err)
		}
		if len(deliveries) == 0 {
			break
		}
		batchResults := service.deliverBatch(ctx, executionAccountID, deliveries)
		for index, intentResult := range batchResults {
			if intentResult.Error != nil {
				result.errors = append(result.errors, fmt.Errorf("submit %s: %w", deliveries[index].ClientOrderID, intentResult.Error))
			}
			result.intents = append(result.intents, intentResult)
		}
		if len(deliveries) < defaultDeliveryBatch {
			break
		}
	}
	return result, nil
}

// deliverBatch submits one claimed batch of a single wallet and returns one
// result per delivery, in claim order. With deliveryConcurrency <= 1 it is the
// plain sequential loop. Otherwise up to deliveryConcurrency submissions are in
// flight, started in claim order; their reservation step is serialized in that
// same order through a port.ReservationSequence, so when the wallet cannot fund
// the whole batch the orders that win the money are the ones the strategy ranked
// first.
func (service *Service) deliverBatch(ctx context.Context, executionAccountID string, deliveries []domain.DecisionIntentDelivery) []IntentResult {
	startedAt := time.Now()
	concurrency := service.deliveryConcurrency
	results := make([]IntentResult, len(deliveries))
	if concurrency <= 1 || len(deliveries) <= 1 {
		concurrency = 1
		for index, delivery := range deliveries {
			results[index] = service.processDelivery(ctx, delivery)
		}
	} else {
		sequence := port.NewReservationSequence(len(deliveries))
		slots := make(chan struct{}, concurrency)
		var wg sync.WaitGroup
		for index, delivery := range deliveries {
			// Blocking here, in claim order, guarantees that every lower index has
			// already started and will release its turn, so a turn never waits
			// for an order that has not been scheduled.
			slots <- struct{}{}
			wg.Add(1)
			go func(index int, delivery domain.DecisionIntentDelivery) {
				defer wg.Done()
				defer func() { <-slots }()
				turn := sequence.Turn(index)
				defer turn.Release()
				results[index] = service.processDelivery(port.WithReservationTurn(ctx, turn), delivery)
			}(index, delivery)
		}
		wg.Wait()
	}
	var submitted, rejected, unknown, other int
	for _, result := range results {
		switch result.DeliveryStatus {
		case domain.DecisionIntentSubmitted:
			submitted++
		case domain.DecisionIntentFailed:
			rejected++
		case domain.DecisionIntentUnknown:
			unknown++
		default:
			other++
		}
	}
	logger := service.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Info("decision intent batch delivered",
		"execution_account_id", executionAccountID,
		"batch_size", len(deliveries),
		"concurrency", concurrency,
		"elapsed_ms", time.Since(startedAt).Milliseconds(),
		"submitted", submitted, "rejected", rejected, "unknown", unknown, "other", other,
	)
	return results
}

// processDelivery submits one claimed intent and records the durable outcome.
func (service *Service) processDelivery(ctx context.Context, delivery domain.DecisionIntentDelivery) IntentResult {
	intentResult := IntentResult{
		Intent: delivery.Intent, DeliveryStatus: delivery.Status, DeliveryAttempt: delivery.Attempt,
	}
	// A persisted delivery may predate a venue route entering
	// maintenance-only mode. Keep the lease durable without creating a
	// new execution order or failing process startup; a later healthy
	// restart requeues and resumes the exact frozen intent.
	if service.submissionPolicy != nil && !service.submissionPolicy.Enabled(delivery.Intent) {
		intentResult.SubmissionDisabled = true
		return intentResult
	}
	intentResult.Result, intentResult.Error = service.executor.Submit(ctx, delivery.Intent)
	completion, complete := decisionIntentCompletion(intentResult.Result, intentResult.Error)
	if complete {
		if completeErr := service.recorder.CompleteIntent(ctx, delivery.ClientOrderID, delivery.Attempt, completion); completeErr != nil {
			intentResult.Error = errors.Join(intentResult.Error, fmt.Errorf("complete durable strategy intent: %w", completeErr))
		} else {
			intentResult.DeliveryStatus = completion.Status
			intentResult.AwaitingFillEvidence = intentResult.Error == nil && intentResult.Result.Order.AwaitingFillEvidence()
			if !intentResult.AwaitingFillEvidence &&
				(completion.Status == domain.DecisionIntentFailed || completion.Status == domain.DecisionIntentUnknown) {
				intentResult.Error = errors.Join(intentResult.Error, fmt.Errorf(
					"execution order %s completed durable delivery as %s (%s)",
					completion.OrderID, completion.Status, completion.OrderStatus,
				))
			}
		}
	} else if intentResult.Error == nil {
		intentResult.Error = fmt.Errorf("execution did not return a durable order id; delivery remains leased for recovery")
	}
	return intentResult
}

type deliveryCohort struct {
	executionAccountIDs []string
	side                domain.Side
}

func (service *Service) deliveryCohorts() []deliveryCohort {
	if service.entrySubmissionDisabled {
		return []deliveryCohort{{executionAccountIDs: service.activeExecutionAccountIDs, side: domain.SideSell}}
	}
	result := make([]deliveryCohort, 0, 2)
	if len(service.entryEnabledExecutionAccountIDs) > 0 {
		result = append(result, deliveryCohort{executionAccountIDs: service.entryEnabledExecutionAccountIDs})
	}
	if len(service.entryDisabledExecutionAccountIDs) > 0 {
		result = append(result, deliveryCohort{
			executionAccountIDs: service.entryDisabledExecutionAccountIDs,
			side:                domain.SideSell,
		})
	}
	return result
}

// decisionIntentCompletion marks a delivery terminal only after execution has
// durably claimed an order_id. An infrastructure failure before that point is
// left SUBMITTING so its lease can expire and be retried without data loss.
func decisionIntentCompletion(result port.OrderSubmitResult, submitErr error) (domain.DecisionIntentCompletion, bool) {
	if strings.TrimSpace(result.Order.ID) == "" {
		return domain.DecisionIntentCompletion{}, false
	}
	completion := domain.DecisionIntentCompletion{
		OrderID: result.Order.ID, OrderStatus: result.Order.Status,
	}
	if submitErr != nil {
		completion.LastError = submitErr.Error()
	}
	switch result.Order.Status {
	case domain.OrderStatusRejected:
		completion.Status = domain.DecisionIntentFailed
	case domain.OrderStatusUnknown, domain.OrderStatusManualReview:
		completion.Status = domain.DecisionIntentUnknown
	default:
		completion.Status = domain.DecisionIntentSubmitted
	}
	return completion, true
}

// normalizeBindings 规范化 Bindings：每个执行账户一条，账户各自交易一个平台。
// Several accounts may share a model or a strategy; ownership is the account.
func normalizeBindings(bindings []domain.StrategyExecutionBinding) ([]domain.StrategyExecutionBinding, error) {
	if len(bindings) == 0 {
		return nil, fmt.Errorf("at least one model/strategy/execution account binding is required")
	}
	result := make([]domain.StrategyExecutionBinding, len(bindings))
	seenAccounts := make(map[string]struct{}, len(bindings))
	for index, binding := range bindings {
		binding = binding.Normalize()
		if err := binding.Validate(); err != nil {
			return nil, fmt.Errorf("binding %d: %w", index, err)
		}
		if _, exists := seenAccounts[binding.ExecutionAccountID]; exists {
			return nil, fmt.Errorf("execution account %q is bound more than once", binding.ExecutionAccountID)
		}
		seenAccounts[binding.ExecutionAccountID] = struct{}{}
		result[index] = binding
	}
	// The configuration order is kept: it is the execution order inside each
	// venue lane (Run runs the two venues in parallel), and it decides which
	// account leads its (venue, strategy) group.
	return result, nil
}

// groupLeaders returns, for every follower account, the leader of its group:
// the first account in configuration order with the same venue and strategy.
// A group of one account has no follower. Only active (not quarantined)
// accounts form groups; whether the leader may buy does not matter.
func groupLeaders(bindings []domain.StrategyExecutionBinding) map[string]domain.StrategyExecutionBinding {
	type groupKey struct {
		venue    domain.MarketSource
		strategy string
	}
	first := make(map[groupKey]domain.StrategyExecutionBinding, len(bindings))
	leaders := make(map[string]domain.StrategyExecutionBinding)
	for _, binding := range bindings {
		key := groupKey{venue: binding.MarketSource.Normalize(), strategy: binding.StrategyID}
		leader, exists := first[key]
		if !exists {
			first[key] = binding
			continue
		}
		leaders[binding.ExecutionAccountID] = leader
	}
	return leaders
}

// normalizeBoundAccounts validates one account-level switch list against the
// configured bindings: every entry must be non-empty, unique, and bound. The
// label names the switch in error messages ("submission-disabled", ...).
func normalizeBoundAccounts(
	bindings []domain.StrategyExecutionBinding,
	accounts []string,
	label string,
) ([]string, map[string]struct{}, error) {
	bound := make(map[string]struct{}, len(bindings))
	for _, binding := range bindings {
		bound[binding.ExecutionAccountID] = struct{}{}
	}
	result := make([]string, 0, len(accounts))
	seen := make(map[string]struct{}, len(accounts))
	for index, rawAccountID := range accounts {
		accountID := strings.TrimSpace(rawAccountID)
		if accountID == "" {
			return nil, nil, fmt.Errorf("%s account %d is empty", label, index)
		}
		if _, duplicate := seen[accountID]; duplicate {
			return nil, nil, fmt.Errorf("duplicate %s account %q", label, accountID)
		}
		if _, exists := bound[accountID]; !exists {
			return nil, nil, fmt.Errorf("%s account %q is not a configured binding", label, accountID)
		}
		seen[accountID] = struct{}{}
		result = append(result, accountID)
	}
	sort.Strings(result)
	return result, seen, nil
}

func filterSubmissionEnabledBindings(
	bindings []domain.StrategyExecutionBinding,
	disabledAccounts map[string]struct{},
) []domain.StrategyExecutionBinding {
	result := make([]domain.StrategyExecutionBinding, 0, len(bindings))
	for _, binding := range bindings {
		if _, disabled := disabledAccounts[binding.ExecutionAccountID]; disabled {
			continue
		}
		result = append(result, binding)
	}
	return result
}

func filterEntryDisabledBindings(
	bindings []domain.StrategyExecutionBinding,
	disabledAccounts map[string]struct{},
) []domain.StrategyExecutionBinding {
	result := make([]domain.StrategyExecutionBinding, 0, len(disabledAccounts))
	for _, binding := range bindings {
		if _, disabled := disabledAccounts[binding.ExecutionAccountID]; disabled {
			result = append(result, binding)
		}
	}
	return result
}

// executionAccountIDs returns the bindings' accounts in delivery order:
// Polymarket accounts first, then Kalshi accounts, each sorted by ID.
func executionAccountIDs(bindings []domain.StrategyExecutionBinding) []string {
	result := make([]string, 0, len(bindings))
	for _, binding := range bindings {
		result = append(result, binding.ExecutionAccountID)
	}
	sort.Slice(result, func(i, j int) bool {
		leftKalshi, rightKalshi := domain.IsKalshiExecutionAccount(result[i]), domain.IsKalshiExecutionAccount(result[j])
		if leftKalshi != rightKalshi {
			return !leftKalshi
		}
		return result[i] < result[j]
	})
	return result
}

// configuredPredictionModels 返回去重且稳定排序的上游模型身份。
func configuredPredictionModels(bindings []domain.StrategyExecutionBinding) []string {
	models := make(map[string]struct{}, len(bindings))
	for _, binding := range bindings {
		models[binding.PredictionModelID] = struct{}{}
	}
	result := make([]string, 0, len(models))
	for modelID := range models {
		result = append(result, modelID)
	}
	sort.Strings(result)
	return result
}

// filterAvailablePredictions checks account routes before selecting a revision.
// One model/run may be in use on both channels in the same cycle.
func filterAvailablePredictions(predictions []domain.Prediction, bindings []domain.StrategyExecutionBinding, freshAfter time.Time) ([]domain.Prediction, error) {
	for _, b := range bindings {
		if !b.PredictionSourceMode.Valid() {
			return nil, fmt.Errorf("invalid prediction source mode %q for account %q", b.PredictionSourceMode, b.ExecutionAccountID)
		}
	}
	fresh := make([]domain.Prediction, 0, len(predictions))
	for _, p := range predictions {
		if p.PredictionAsOf.Before(freshAfter) || p.CompletedAt.Before(freshAfter) {
			continue
		}
		for _, b := range bindings {
			if b.SelectsPrediction(p) {
				fresh = append(fresh, p)
				break
			}
		}
	}
	return fresh, nil
}

// Resolve legacy defaults once, on the normalized copy. Selection and
// leader matching always consult the binding, never a model-only map.
func resolvePredictionSourceModes(bindings []domain.StrategyExecutionBinding, defaults map[string]domain.PredictionSourceMode) error {
	configured := make(map[string]bool)
	for i, b := range bindings {
		modelID := b.PredictionModelID
		configured[modelID] = true
		mode := b.PredictionSourceMode
		if mode == "" {
			mode = defaults[modelID]
		}
		if mode == "" {
			return fmt.Errorf("prediction source mode is missing for configured model %q", modelID)
		}
		if !mode.Valid() {
			return fmt.Errorf("prediction source mode for configured model %q is unknown: %q", modelID, mode)
		}
		bindings[i].PredictionSourceMode = mode
	}
	for modelID := range defaults {
		if !configured[modelID] {
			return fmt.Errorf("prediction source mode is configured for unknown model %q", modelID)
		}
	}
	return nil
}

// predictionsForBinding 选择该账户的上游预测模型和预测序号、且属于该账户平台的 Market，
// 再投影为 Python 和执行层使用的业务模型名。缺少该序号的预测时不使用其他序号补齐。
// 只修改副本，原始 PIT snapshot 始终保留上游 producer identity。
func predictionsForBinding(predictions []domain.Prediction, binding domain.StrategyExecutionBinding) []domain.Prediction {
	source := binding.MarketSource.Normalize()
	result := make([]domain.Prediction, 0)
	for _, prediction := range predictions {
		if prediction.MarketSource.Normalize() != source || !binding.SelectsPrediction(prediction) {
			continue
		}
		prediction.Model.Name = binding.ModelID
		result = append(result, prediction)
	}
	return result
}

// booksForTargets 按目标顺序选取共享订单簿快照。
func booksForTargets(targets []domain.BookTarget, books []domain.OrderBookSnapshot) ([]domain.OrderBookSnapshot, error) {
	byToken := make(map[string]domain.OrderBookSnapshot, len(books))
	for _, book := range books {
		byToken[book.TokenID] = book
	}
	result := make([]domain.OrderBookSnapshot, 0, len(targets))
	for _, target := range targets {
		book, found := byToken[target.TokenID]
		if !found {
			return nil, fmt.Errorf("shared orderbook snapshot is missing token %q", target.TokenID)
		}
		result = append(result, book)
	}
	return result, nil
}

// buildBookTargets 根据预测结果构建去重的行情采集目标。
func buildBookTargets(predictions []domain.Prediction) ([]domain.BookTarget, error) {
	return buildInputTargets(predictions, nil)
}

// buildInputTargets 根据预测和持仓构建去重且身份一致的行情目标。
func buildInputTargets(predictions []domain.Prediction, positions []domain.StrategyPositionLot) ([]domain.BookTarget, error) {
	byToken := make(map[string]domain.BookTarget)
	for _, prediction := range predictions {
		for _, outcome := range prediction.Outcomes {
			target, err := (domain.BookTargetParams{
				MarketSource: prediction.MarketSource,
				MarketID:     prediction.MarketID,
				ConditionID:  prediction.ConditionID,
				OutcomeIndex: outcome.Index,
				TokenID:      outcome.TokenID,
				OutcomeID:    outcome.OutcomeID,
			}).Build()
			if err != nil {
				return nil, err
			}
			if existing, found := byToken[target.TokenID]; found && existing != target {
				return nil, fmt.Errorf("token %q has conflicting market identity", target.TokenID)
			}
			byToken[target.TokenID] = target
		}
	}
	for _, lot := range positions {
		// Kalshi identity is condition+outcome, so the lot must carry the YES/NO
		// outcome its token encodes; Polymarket lots have no outcome id.
		outcomeID, err := executionOutcomeID(lot.MarketSource, lot.ConditionID, lot.TokenID)
		if err != nil {
			return nil, err
		}
		target, err := (domain.BookTargetParams{
			MarketSource: lot.MarketSource, MarketID: lot.MarketID, ConditionID: lot.ConditionID,
			OutcomeIndex: lot.OutcomeIndex, TokenID: lot.TokenID, OutcomeID: outcomeID,
		}).Build()
		if err != nil {
			return nil, err
		}
		if existing, found := byToken[target.TokenID]; found && existing != target {
			return nil, fmt.Errorf("position token %q has conflicting market identity", target.TokenID)
		}
		byToken[target.TokenID] = target
	}
	targets := make([]domain.BookTarget, 0, len(byToken))
	for _, target := range byToken {
		targets = append(targets, target)
	}
	sortBookTargets(targets)
	return targets, nil
}

// sortBookTargets orders capture targets by condition, then outcome index.
func sortBookTargets(targets []domain.BookTarget) {
	sort.Slice(targets, func(i, j int) bool {
		if targets[i].ConditionID != targets[j].ConditionID {
			return targets[i].ConditionID < targets[j].ConditionID
		}
		return targets[i].OutcomeIndex < targets[j].OutcomeIndex
	})
}

// alignBooks 按目标身份对齐 Books。
func alignBooks(targets []domain.BookTarget, books []domain.OrderBookSnapshot, observedAt time.Time) ([]domain.OrderBookSnapshot, error) {
	byToken := make(map[string]domain.OrderBookSnapshot, len(books))
	for _, book := range books {
		if _, exists := byToken[book.TokenID]; exists {
			return nil, fmt.Errorf("orderbook source returned duplicate token %q", book.TokenID)
		}
		byToken[book.TokenID] = book
	}
	result := make([]domain.OrderBookSnapshot, 0, len(targets))
	for _, target := range targets {
		book, found := byToken[target.TokenID]
		if !found {
			book = domain.OrderBookSnapshot{
				MarketSource: target.MarketSource,
				MarketID:     target.MarketID,
				ConditionID:  target.ConditionID,
				OutcomeIndex: target.OutcomeIndex,
				TokenID:      target.TokenID,
				OutcomeID:    target.OutcomeID,
				Status:       domain.OrderBookStatusMissing,
				DepthLimit:   domain.StrategyOrderBookDepth,
				ObservedAt:   observedAt,
				Bids:         []domain.PriceLevel{},
				Asks:         []domain.PriceLevel{},
				ErrorCode:    "SOURCE_DID_NOT_RETURN_TOKEN",
			}
		} else if book.MarketSource.Normalize() != target.MarketSource.Normalize() || book.MarketID != target.MarketID ||
			book.ConditionID != target.ConditionID || book.OutcomeIndex != target.OutcomeIndex ||
			strings.ToUpper(strings.TrimSpace(book.OutcomeID)) != strings.ToUpper(strings.TrimSpace(target.OutcomeID)) {
			return nil, fmt.Errorf("orderbook token %q has mismatched market identity", target.TokenID)
		}
		book = failClosedInvalidMinimumOrderSize(book)
		book = normalizeFailedOrderBook(book)
		if len(book.Bids) > 0 {
			book.BestBid = book.Bids[0].Price
		}
		if len(book.Asks) > 0 {
			book.BestAsk = book.Asks[0].Price
		}
		if err := book.Validate(); err != nil {
			return nil, fmt.Errorf("invalid orderbook for token %q: %w", book.TokenID, err)
		}
		result = append(result, book)
		delete(byToken, target.TokenID)
	}
	if len(byToken) != 0 {
		return nil, fmt.Errorf("orderbook source returned an unexpected token")
	}
	return result, nil
}

func normalizeFailedOrderBook(book domain.OrderBookSnapshot) domain.OrderBookSnapshot {
	if book.Status != domain.OrderBookStatusMissing && book.Status != domain.OrderBookStatusError {
		return book
	}
	book.BestBid = ""
	book.BestAsk = ""
	book.Bids = []domain.PriceLevel{}
	book.Asks = []domain.PriceLevel{}
	return book
}

// failClosedInvalidMinimumOrderSize isolates one upstream market whose minimum
// size metadata is unusable. The ERROR book remains visible to the strategy,
// while the execution path rejects every intent against a non-OK book. This
// prevents one malformed market from aborting the complete account cycle.
func failClosedInvalidMinimumOrderSize(book domain.OrderBookSnapshot) domain.OrderBookSnapshot {
	if book.MinOrderSize.IsEmpty() {
		return book
	}
	sign, err := book.MinOrderSize.Sign()
	if err == nil && sign > 0 {
		return book
	}
	book.Status = domain.OrderBookStatusError
	book.MinOrderSize = ""
	book.BestBid = ""
	book.BestAsk = ""
	book.Bids = []domain.PriceLevel{}
	book.Asks = []domain.PriceLevel{}
	book.ErrorCode = "INVALID_MIN_ORDER_SIZE"
	return book
}

func sameAdmittedPredictions(frozen, admitted []domain.Prediction) bool {
	if len(frozen) != len(admitted) {
		return false
	}
	// The request builder preserves deterministic PIT order. No fallback to
	// a newer revision, a different run, or another channel is allowed.
	return slices.EqualFunc(frozen, admitted, func(a, b domain.Prediction) bool {
		return a.PredictionID == b.PredictionID && a.SourceJobID == b.SourceJobID && a.SandboxID == b.SandboxID &&
			a.Model == b.Model && a.MarketSource.Normalize() == b.MarketSource.Normalize() &&
			a.MarketID == b.MarketID && a.ConditionID == b.ConditionID && a.NegRisk == b.NegRisk &&
			a.PredictionAsOf.Equal(b.PredictionAsOf) && slices.Equal(a.Outcomes, b.Outcomes) &&
			(a.PredictionRun == 0 || a.EffectiveRun() == b.EffectiveRun()) &&
			(a.GenerationID == 0 || a.GenerationID == b.GenerationID)
	})
}

// validateClaimedInput 校验 Claimed Input 的字段和业务约束。
func validateClaimedInput(request domain.StrategyDecisionRequest, expectedCycleID string, expectedContext domain.StrategyExecutionContext, expectedDecisionAt time.Time) error {
	if request.SchemaVersion != domain.StrategyInputSchemaVersion || request.CycleID != expectedCycleID || request.InputID == "" ||
		!request.Context.Equal(expectedContext) || !request.DecisionAt.Equal(expectedDecisionAt) {
		return fmt.Errorf("claimed strategy input identity is invalid")
	}
	if request.PredictionScope != domain.PredictionScopeAllEffective {
		return fmt.Errorf("claimed strategy input must contain all effective predictions")
	}
	if err := validateExecutionConstraints(request.ExecutionConstraints); err != nil {
		return fmt.Errorf("claimed strategy execution constraints: %w", err)
	}
	tokens := make(map[string]domain.BookTarget)
	for _, prediction := range request.Predictions {
		if strings.TrimSpace(prediction.Model.Name) != request.Context.ModelID {
			return fmt.Errorf("claimed strategy input contains prediction from another model")
		}
		if err := prediction.Validate(request.DecisionAt); err != nil {
			return fmt.Errorf("claimed strategy prediction %q: %w", prediction.PredictionID, err)
		}
		for _, outcome := range prediction.Outcomes {
			target := claimedBookIdentity(prediction.MarketSource, prediction.MarketID, prediction.ConditionID,
				outcome.Index, outcome.TokenID, outcome.OutcomeID)
			if existing, exists := tokens[outcome.TokenID]; exists && existing != target {
				return fmt.Errorf("claimed strategy prediction token %q has conflicting market identity", outcome.TokenID)
			}
			tokens[outcome.TokenID] = target
		}
	}
	seenLots := make(map[string]struct{}, len(request.Positions))
	for _, lot := range request.Positions {
		if err := lot.Validate(request.DecisionAt); err != nil {
			return fmt.Errorf("claimed strategy position lot %q: %w", lot.LotID, err)
		}
		if _, exists := seenLots[lot.LotID]; exists {
			return fmt.Errorf("claimed strategy input contains duplicate position lot %q", lot.LotID)
		}
		seenLots[lot.LotID] = struct{}{}
		outcomeID, err := executionOutcomeID(lot.MarketSource, lot.ConditionID, lot.TokenID)
		if err != nil {
			return fmt.Errorf("claimed strategy position lot %q: %w", lot.LotID, err)
		}
		target := claimedBookIdentity(lot.MarketSource, lot.MarketID, lot.ConditionID, lot.OutcomeIndex, lot.TokenID, outcomeID)
		if existing, exists := tokens[lot.TokenID]; exists && existing != target {
			return fmt.Errorf("claimed strategy position token %q has conflicting market identity", lot.TokenID)
		}
		tokens[lot.TokenID] = target
	}
	if len(request.OrderBooks) != len(tokens) {
		return fmt.Errorf("claimed strategy input must contain one orderbook for every prediction or position token")
	}
	for _, book := range request.OrderBooks {
		if err := book.Validate(); err != nil {
			return fmt.Errorf("claimed strategy orderbook %q: %w", book.TokenID, err)
		}
		if book.DepthLimit != domain.StrategyOrderBookDepth {
			return fmt.Errorf("claimed strategy orderbook %q must have depth_limit=%d", book.TokenID, domain.StrategyOrderBookDepth)
		}
		target, exists := tokens[book.TokenID]
		if !exists || target.MarketSource.Normalize() != book.MarketSource.Normalize() || target.MarketID != book.MarketID ||
			target.ConditionID != book.ConditionID || target.OutcomeIndex != book.OutcomeIndex ||
			strings.ToUpper(strings.TrimSpace(target.OutcomeID)) != strings.ToUpper(strings.TrimSpace(book.OutcomeID)) {
			return fmt.Errorf("claimed strategy orderbook %q has unexpected identity", book.TokenID)
		}
		delete(tokens, book.TokenID)
	}
	if len(tokens) != 0 {
		return fmt.Errorf("claimed strategy input is missing an orderbook")
	}
	inputID, err := domain.ComputeStrategyInputID(request)
	if err != nil {
		return err
	}
	if inputID != request.InputID {
		return fmt.Errorf("claimed strategy input hash does not match its payload")
	}
	return nil
}

// claimedBookIdentity 以统一口径表示已领取输入中的盘口身份，使预测与持仓批次可直接比较。
func claimedBookIdentity(
	source domain.MarketSource, marketID, conditionID string, outcomeIndex int, tokenID, outcomeID string,
) domain.BookTarget {
	return domain.BookTarget{
		MarketSource: source.Normalize(), MarketID: marketID, ConditionID: conditionID,
		OutcomeIndex: outcomeIndex, TokenID: tokenID, OutcomeID: strings.ToUpper(strings.TrimSpace(outcomeID)),
	}
}

// validateExecutionConstraints 校验 Execution Constraints 的字段和业务约束。
func validateExecutionConstraints(constraints domain.StrategyExecutionConstraints) error {
	if constraints.SizeUnit != "SHARES" || constraints.SizeDecimalPlaces != 2 || constraints.BuyNotionalDecimals != 4 ||
		constraints.PriceProtectionPolicy != domain.StrategyPriceProtectionDepthAwareLimit ||
		constraints.MaxPriceSlippageTicks < 1 || constraints.MaxPriceSlippageTicks > domain.DefaultStrategyMaxPriceSlippageTicks ||
		len(constraints.AllowedTimeInForce) == 0 || len(constraints.AllowedTimeInForce) > 2 {
		return fmt.Errorf("unsupported strategy execution constraint set")
	}
	// Frozen inputs from before the IOC rollout carry ["FOK"]; current inputs
	// carry ["IOC","FOK"]. Both are valid whitelists of the same two values.
	seenTimeInForce := make(map[domain.TimeInForce]struct{}, len(constraints.AllowedTimeInForce))
	for _, timeInForce := range constraints.AllowedTimeInForce {
		if timeInForce != domain.TimeInForceFOK && timeInForce != domain.TimeInForceIOC {
			return fmt.Errorf("unsupported strategy execution constraint set")
		}
		if _, duplicate := seenTimeInForce[timeInForce]; duplicate {
			return fmt.Errorf("unsupported strategy execution constraint set")
		}
		seenTimeInForce[timeInForce] = struct{}{}
	}
	if sign, err := constraints.MinimumBuyNotional.Sign(); err != nil || sign <= 0 {
		return fmt.Errorf("minimum_buy_notional must be positive")
	}
	return nil
}

// expectedEvaluation 表示后端使用的 expectedEvaluation 类型。
type expectedEvaluation struct {
	prediction domain.Prediction
	outcome    domain.PredictionOutcome
}

// validateResponse 校验 Response 的字段和业务约束。
func validateResponse(request domain.StrategyDecisionRequest, response domain.StrategyDecisionResponse, venue string) ([]domain.OrderIntent, error) {
	return validateResponseWithEntryPolicy(request, response, venue, true, "")
}

// validateResponseWithEntryPolicy keeps the frozen input truthful during a
// model-coverage incident while enforcing a hard Go-side entry gate. Blocked
// BUY proposals are audited in the strategy response but never become durable
// OrderIntents; valid exits in the same response remain executable.
func validateResponseWithEntryPolicy(
	request domain.StrategyDecisionRequest,
	response domain.StrategyDecisionResponse,
	venue string,
	allowEntries bool,
	expectedBlockReason string,
) ([]domain.OrderIntent, error) {
	if err := request.Context.Validate(); err != nil {
		return nil, fmt.Errorf("%w: request execution context: %v", ErrInvalidStrategy, err)
	}
	if allowEntries {
		if expectedBlockReason != "" || response.EntryPolicy != nil {
			return nil, fmt.Errorf("%w: healthy Trading entry policy must be absent", ErrInvalidStrategy)
		}
	} else if expectedBlockReason == "" || response.EntryPolicy == nil || response.EntryPolicy.Enabled ||
		response.EntryPolicy.BlockReason != expectedBlockReason {
		return nil, fmt.Errorf("%w: blocked Trading entry policy mismatch", ErrInvalidStrategy)
	}
	if response.SchemaVersion != domain.StrategyOutputSchemaVersion || response.CycleID != request.CycleID ||
		response.InputID != request.InputID || !response.Context.Equal(request.Context) {
		return nil, fmt.Errorf("%w: schema, cycle, input, or execution context mismatch", ErrInvalidStrategy)
	}
	if response.DecidedAt.IsZero() || response.DecidedAt.Before(request.DecisionAt) {
		return nil, fmt.Errorf("%w: decided_at is invalid", ErrInvalidStrategy)
	}
	expected := make(map[string]expectedEvaluation)
	for _, prediction := range request.Predictions {
		for _, outcome := range prediction.Outcomes {
			expected[evaluationKey(prediction.PredictionID, outcome.TokenID)] = expectedEvaluation{prediction: prediction, outcome: outcome}
		}
	}
	if len(response.Evaluations) != len(expected) {
		return nil, fmt.Errorf("%w: expected %d evaluations, got %d", ErrInvalidStrategy, len(expected), len(response.Evaluations))
	}
	seenEvaluations := make(map[string]struct{}, len(response.Evaluations))
	seenEvaluationDecisions := make(map[string]struct{}, len(response.Evaluations))
	seenDecisions := make(map[string]struct{}, len(response.Evaluations)+len(response.Exits))
	intents := make([]domain.OrderIntent, 0)
	for index, evaluation := range response.Evaluations {
		key := evaluationKey(evaluation.PredictionID, evaluation.TokenID)
		expectedValue, found := expected[key]
		if !found || evaluation.MarketID != expectedValue.prediction.MarketID ||
			evaluation.ConditionID != expectedValue.prediction.ConditionID || evaluation.OutcomeIndex != expectedValue.outcome.Index {
			return nil, fmt.Errorf("%w: evaluation %d does not belong to the decision input", ErrInvalidStrategy, index)
		}
		if _, exists := seenEvaluations[key]; exists {
			return nil, fmt.Errorf("%w: duplicate evaluation for prediction/token", ErrInvalidStrategy)
		}
		seenEvaluations[key] = struct{}{}
		evaluation.DecisionID = strings.TrimSpace(evaluation.DecisionID)
		evaluation.ReasonCode = domain.StrategyReasonCode(strings.TrimSpace(string(evaluation.ReasonCode)))
		if evaluation.DecisionID == "" || evaluation.ReasonCode == "" {
			return nil, fmt.Errorf("%w: evaluation %d requires decision_id and reason_code", ErrInvalidStrategy, index)
		}
		if _, exists := seenEvaluationDecisions[evaluation.DecisionID]; exists {
			return nil, fmt.Errorf("%w: duplicate decision_id %q", ErrInvalidStrategy, evaluation.DecisionID)
		}
		seenEvaluationDecisions[evaluation.DecisionID] = struct{}{}
		// A coverage-suppressed SUBMIT never becomes an intent, so its
		// audit-only decision ID must not be able to suppress an independent
		// SELL exit. It remains unique among evaluations.
		if evaluation.Action != domain.StrategyActionSubmit || allowEntries {
			if _, exists := seenDecisions[evaluation.DecisionID]; exists {
				return nil, fmt.Errorf("%w: duplicate decision_id %q", ErrInvalidStrategy, evaluation.DecisionID)
			}
			seenDecisions[evaluation.DecisionID] = struct{}{}
		}
		if math.IsNaN(evaluation.Evidence.Probability) || math.IsInf(evaluation.Evidence.Probability, 0) ||
			math.Abs(evaluation.Evidence.Probability-expectedValue.outcome.Probability) > 1e-12 {
			return nil, fmt.Errorf("%w: evaluation %d probability does not match the input", ErrInvalidStrategy, index)
		}
		if err := validateEvidenceMetrics(
			evaluation.Evidence, request, evaluation.TokenID,
			evaluation.Action == domain.StrategyActionSubmit && allowEntries,
		); err != nil {
			return nil, fmt.Errorf("%w: evaluation %d: %v", ErrInvalidStrategy, index, err)
		}
		requiredReason := inputFailureReason(request, evaluation.TokenID)
		switch evaluation.Action {
		case domain.StrategyActionSkip:
			if evaluation.Order != nil {
				return nil, fmt.Errorf("%w: SKIP evaluation %d must not contain order parameters", ErrInvalidStrategy, index)
			}
			if !validSkipReason(evaluation.ReasonCode) {
				return nil, fmt.Errorf("%w: evaluation %d has unsupported SKIP reason_code %q", ErrInvalidStrategy, index, evaluation.ReasonCode)
			}
			if requiredReason != "" && evaluation.ReasonCode != requiredReason {
				return nil, fmt.Errorf("%w: evaluation %d must map input status to %s", ErrInvalidStrategy, index, requiredReason)
			}
		case domain.StrategyActionSubmit:
			if !allowEntries {
				continue
			}
			if requiredReason != "" {
				return nil, fmt.Errorf("%w: evaluation %d cannot SUBMIT with %s input", ErrInvalidStrategy, index, requiredReason)
			}
			if evaluation.ReasonCode != domain.StrategyReasonEntrySignal {
				return nil, fmt.Errorf("%w: evaluation %d SUBMIT reason_code must be ENTRY_SIGNAL", ErrInvalidStrategy, index)
			}
			intent, err := buildEntryIntent(request, response.DecidedAt, evaluation, venue)
			if err != nil {
				return nil, fmt.Errorf("%w: evaluation %d: %v", ErrInvalidStrategy, index, err)
			}
			intents = append(intents, intent)
		default:
			return nil, fmt.Errorf("%w: evaluation %d has unsupported action %q", ErrInvalidStrategy, index, evaluation.Action)
		}
	}
	seenExits := make(map[string]struct{}, len(response.Exits))
	for index, exit := range response.Exits {
		exit.DecisionID = strings.TrimSpace(exit.DecisionID)
		exit.LotID = strings.TrimSpace(exit.LotID)
		exit.TokenID = strings.TrimSpace(exit.TokenID)
		exit.ReasonCode = domain.StrategyReasonCode(strings.TrimSpace(string(exit.ReasonCode)))
		if exit.DecisionID == "" || exit.LotID == "" || exit.TokenID == "" {
			return nil, fmt.Errorf("%w: exit %d requires decision_id, lot_id, and token_id", ErrInvalidStrategy, index)
		}
		if _, exists := seenDecisions[exit.DecisionID]; exists {
			return nil, fmt.Errorf("%w: duplicate decision_id %q", ErrInvalidStrategy, exit.DecisionID)
		}
		seenDecisions[exit.DecisionID] = struct{}{}
		if _, exists := seenExits[exit.LotID]; exists {
			return nil, fmt.Errorf("%w: duplicate exit for lot %q", ErrInvalidStrategy, exit.LotID)
		}
		seenExits[exit.LotID] = struct{}{}
		intent, err := buildExitIntent(request, response.DecidedAt, exit, venue)
		if err != nil {
			return nil, fmt.Errorf("%w: exit %d: %v", ErrInvalidStrategy, index, err)
		}
		intents = append(intents, intent)
	}
	return intents, nil
}

// buildEntryIntent 根据已验证的策略评估构建买入订单意图。
func buildEntryIntent(request domain.StrategyDecisionRequest, signalAt time.Time, evaluation domain.StrategyEvaluation, venue string) (domain.OrderIntent, error) {
	if evaluation.Order == nil {
		return domain.OrderIntent{}, fmt.Errorf("SUBMIT requires order parameters")
	}
	order := *evaluation.Order
	if err := request.Context.Validate(); err != nil {
		return domain.OrderIntent{}, err
	}
	prediction, found := strategyPrediction(request.Predictions, evaluation.PredictionID)
	if !found || evaluation.OutcomeIndex < 0 || evaluation.OutcomeIndex >= len(prediction.Outcomes) {
		return domain.OrderIntent{}, fmt.Errorf("strategy prediction/outcome identity is missing")
	}
	book, found := strategyBook(request.OrderBooks, evaluation.TokenID)
	if !found || book.Status != domain.OrderBookStatusOK {
		return domain.OrderIntent{}, fmt.Errorf("SUBMIT requires an OK orderbook")
	}
	if err := validateStrategyOrderForMarket(
		order, domain.SideBuy, book, request.ExecutionConstraints, prediction.MarketSource,
	); err != nil {
		return domain.OrderIntent{}, err
	}
	roundedSize, err := roundBuyShares(order.Size)
	if err != nil {
		return domain.OrderIntent{}, fmt.Errorf("round BUY order.size: %w", err)
	}
	order.Size = roundedSize
	outcomeIndex := evaluation.OutcomeIndex
	intentVenue, err := prediction.MarketSource.Venue(venue)
	if err != nil {
		return domain.OrderIntent{}, err
	}
	expectedNegRisk := prediction.NegRisk
	marketSnapshotAt := book.SourceAt
	signalAt = signalAt.UTC()
	limitPrice := domain.Decimal("")
	if order.Type == domain.OrderTypeLimit {
		limitPrice = order.WorstPrice
	}
	metadata := map[string]string{
		"cycle_id":                 request.CycleID,
		"input_id":                 request.InputID,
		"prediction_id":            evaluation.PredictionID,
		"strategy_decision_id":     evaluation.DecisionID,
		"strategy_reason_code":     string(evaluation.ReasonCode),
		"strategy_reference_price": book.Asks[0].Price.String(),
		"strategy_worst_price":     order.WorstPrice.String(),
		"predicted_probability":    strconv.FormatFloat(evaluation.Evidence.Probability, 'f', -1, 64),
		"market_question":          prediction.Question,
		"model_id":                 request.Context.ModelID,
		"execution_account_id":     request.Context.ExecutionAccountID,
		"market_source":            string(prediction.MarketSource.Normalize()),
		"outcome_id":               prediction.Outcomes[outcomeIndex].OutcomeID,
	}
	executionTimeInForce := venueTimeInForce(order.TimeInForce, domain.SideBuy, prediction.MarketSource)
	if executionTimeInForce != order.TimeInForce {
		metadata["strategy_time_in_force"] = string(order.TimeInForce)
		metadata["execution_time_in_force"] = string(executionTimeInForce)
	}
	if !evaluation.Evidence.Edge.IsEmpty() {
		metadata["strategy_edge"] = evaluation.Evidence.Edge.String()
	}
	if !order.Size.Equal(evaluation.Order.Size) {
		metadata["strategy_requested_size"] = evaluation.Order.Size.String()
	}
	intent, err := (domain.OrderIntentParams{
		ModelID:            request.Context.ModelID,
		StrategyID:         request.Context.StrategyID,
		ExecutionAccountID: request.Context.ExecutionAccountID,
		SignalID:           evaluation.DecisionID,
		ClientOrderID:      clientOrderID(request.CycleID, evaluation.DecisionID),
		Venue:              intentVenue,
		MarketSource:       prediction.MarketSource,
		MarketID:           evaluation.MarketID,
		ConditionID:        evaluation.ConditionID,
		OutcomeIndex:       &outcomeIndex,
		OutcomeName:        prediction.Outcomes[outcomeIndex].Name,
		OutcomeID:          prediction.Outcomes[outcomeIndex].OutcomeID,
		TokenID:            evaluation.TokenID,
		ExpectedNegRisk:    &expectedNegRisk,
		MarketSnapshotAt:   &marketSnapshotAt,
		SignalAt:           &signalAt,
		Side:               domain.SideBuy,
		Type:               order.Type,
		Price:              limitPrice,
		WorstPrice:         order.WorstPrice,
		Size:               order.Size,
		TimeInForce:        executionTimeInForce,
		ExpiresAt:          order.ExpiresAt,
		Metadata:           metadata,
		DecisionQuotes:     buyDecisionQuotes(request.OrderBooks, prediction),
		DecisionMeta:       buyDecisionMeta(prediction),
	}).Build()
	return intent, err
}

// buyDecisionQuotes 从本轮冻结的盘口和预测中取出 YES/NO 两侧的买一卖一与 YES 概率，
// 写到买入单上供逐笔回看。缺书或某一侧为空时对应值留空，不影响下单。
func buyDecisionQuotes(books []domain.OrderBookSnapshot, prediction domain.Prediction) *domain.OrderDecisionQuotes {
	yes, no := -1, -1
	kalshi := prediction.MarketSource.Normalize() == domain.MarketSourceKalshi
	for index, outcome := range prediction.Outcomes {
		if kalshi {
			switch strings.ToUpper(strings.TrimSpace(outcome.OutcomeID)) {
			case "YES":
				yes = index
			case "NO":
				no = index
			}
			continue
		}
		switch outcome.Index {
		case 0:
			yes = index
		case 1:
			no = index
		}
	}
	quotes := &domain.OrderDecisionQuotes{}
	if yes >= 0 {
		outcome := prediction.Outcomes[yes]
		if book, found := strategyBook(books, outcome.TokenID); found {
			quotes.YesBid, quotes.YesAsk = bookTopOfBook(book)
		}
		quotes.YesProbability = unitQuote(domain.Decimal(strconv.FormatFloat(outcome.Probability, 'f', -1, 64)))
	}
	if no >= 0 {
		if book, found := strategyBook(books, prediction.Outcomes[no].TokenID); found {
			quotes.NoBid, quotes.NoAsk = bookTopOfBook(book)
		}
	}
	return quotes
}

// buyDecisionMeta 取出预测快照里官方标注的到期日和市场所属的全部 domain，写到买入单上供复盘；
// 两项都缺失时返回 nil。到期日不合法的时间（零值）记为空，不影响下单。
func buyDecisionMeta(prediction domain.Prediction) *domain.OrderDecisionMeta {
	meta := &domain.OrderDecisionMeta{}
	if prediction.EndAt != nil && !prediction.EndAt.IsZero() {
		endAt := prediction.EndAt.UTC()
		meta.MarketEndAt = &endAt
	}
	for _, name := range prediction.Domains {
		if name = strings.TrimSpace(name); name != "" {
			meta.Domains = append(meta.Domains, name)
		}
	}
	if meta.IsEmpty() {
		return nil
	}
	return meta
}

// bookTopOfBook 返回盘口的买一、卖一；best 字段为空时退回首档，MISSING/ERROR 的书一律为空。
func bookTopOfBook(book domain.OrderBookSnapshot) (domain.Decimal, domain.Decimal) {
	if book.Status == domain.OrderBookStatusMissing || book.Status == domain.OrderBookStatusError {
		return "", ""
	}
	bid, ask := book.BestBid, book.BestAsk
	if bid.IsEmpty() && len(book.Bids) > 0 {
		bid = book.Bids[0].Price
	}
	if ask.IsEmpty() && len(book.Asks) > 0 {
		ask = book.Asks[0].Price
	}
	return unitQuote(bid), unitQuote(ask)
}

// unitQuote 只保留能解析且落在 [0,1] 内的值，其余记为空。这些值只作审计，
// 异常盘口不能让订单写入因 execution_orders 的范围约束或 JSON 编码失败而被阻断。
func unitQuote(value domain.Decimal) domain.Decimal {
	value = domain.Decimal(strings.TrimSpace(value.String()))
	if value.IsEmpty() {
		return ""
	}
	if low, err := value.Compare("0"); err != nil || low < 0 {
		return ""
	}
	if high, err := value.Compare("1"); err != nil || high > 0 {
		return ""
	}
	return value
}

// buildExitIntent 根据策略退出结果构建卖出订单意图。Trading 只核对退出指向的 lot
// 归属和订单参数格式，不对 SELL 施加持有时长、reason_code 枚举、快照价格保护或
// 盘口深度门禁：策略返回的 SELL 就是卖出指令。市场身份、tick 和最新盘口由执行前
// 的市场校验逐单确认，其失败只拒绝该订单，不影响同一响应中的其他 intent。
func buildExitIntent(request domain.StrategyDecisionRequest, signalAt time.Time, exit domain.StrategyExit, venue string) (domain.OrderIntent, error) {
	if exit.ReasonCode == "" {
		return domain.OrderIntent{}, fmt.Errorf("exit requires reason_code")
	}
	lot, found := strategyPositionLot(request.Positions, exit.LotID)
	if !found || lot.TokenID != exit.TokenID {
		return domain.OrderIntent{}, fmt.Errorf("exit lot/token does not belong to the decision input")
	}
	if exit.Order == nil {
		return domain.OrderIntent{}, fmt.Errorf("exit requires order parameters")
	}
	if err := validateStrategyExitOrder(*exit.Order, request.ExecutionConstraints); err != nil {
		return domain.OrderIntent{}, err
	}
	if comparison, err := exit.Order.Size.Compare(lot.Shares); err != nil || comparison > 0 {
		return domain.OrderIntent{}, fmt.Errorf("exit size must not exceed the selected lot's remaining shares")
	}
	outcomeIndex := lot.OutcomeIndex
	outcomeID, err := executionOutcomeID(lot.MarketSource, lot.ConditionID, lot.TokenID)
	if err != nil {
		return domain.OrderIntent{}, err
	}
	expectedNegRisk := lot.NegRisk
	signalAt = signalAt.UTC()
	metadata := map[string]string{
		"cycle_id":             request.CycleID,
		"input_id":             request.InputID,
		"strategy_decision_id": exit.DecisionID,
		"strategy_reason_code": string(exit.ReasonCode),
		"strategy_worst_price": exit.Order.WorstPrice.String(),
		"target_lot_id":        lot.LotID,
		"model_id":             request.Context.ModelID,
		"execution_account_id": request.Context.ExecutionAccountID,
	}
	// The frozen book is audit evidence for the exit, not a precondition: a
	// position whose book was MISSING or ERROR in this cycle can still be sold.
	// Without a usable book the decision time identifies the strategy snapshot.
	marketSnapshotAt := request.DecisionAt.UTC()
	if book, found := strategyBook(request.OrderBooks, lot.TokenID); found && book.Status == domain.OrderBookStatusOK {
		if !book.SourceAt.IsZero() {
			marketSnapshotAt = book.SourceAt.UTC()
		}
		if len(book.Bids) > 0 {
			metadata["strategy_reference_price"] = book.Bids[0].Price.String()
		}
	}
	executionTimeInForce := venueTimeInForce(exit.Order.TimeInForce, domain.SideSell, lot.MarketSource)
	if executionTimeInForce != exit.Order.TimeInForce {
		metadata["strategy_time_in_force"] = string(exit.Order.TimeInForce)
		metadata["execution_time_in_force"] = string(executionTimeInForce)
	}
	intentVenue, err := lot.MarketSource.Venue(venue)
	if err != nil {
		return domain.OrderIntent{}, err
	}
	intent, err := (domain.OrderIntentParams{
		ModelID: request.Context.ModelID, StrategyID: request.Context.StrategyID,
		ExecutionAccountID: request.Context.ExecutionAccountID,
		SignalID:           exit.DecisionID, ClientOrderID: clientOrderID(request.CycleID, exit.DecisionID),
		Venue: intentVenue, MarketSource: lot.MarketSource, MarketID: lot.MarketID, ConditionID: lot.ConditionID,
		OutcomeIndex: &outcomeIndex, OutcomeName: lot.OutcomeName, OutcomeID: outcomeID, TokenID: lot.TokenID,
		TargetLotID: lot.LotID, ExpectedNegRisk: &expectedNegRisk,
		MarketSnapshotAt: &marketSnapshotAt, SignalAt: &signalAt,
		Side: domain.SideSell, Type: exit.Order.Type, Price: exit.Order.WorstPrice,
		WorstPrice: exit.Order.WorstPrice, Size: exit.Order.Size,
		TimeInForce: executionTimeInForce, ExpiresAt: exit.Order.ExpiresAt, Metadata: metadata,
	}).Build()
	return intent, err
}

// validateStrategyExitOrder 只校验 SELL 退出订单的格式：方向、类型、time_in_force、
// 数量精度和价格区间。它不比较快照盘口、不要求保护价内深度，也不检查 min_order_size；
// tick 对齐和市场身份由执行前的市场校验按权威元数据逐单确认。
func validateStrategyExitOrder(order domain.StrategyOrderParams, constraints domain.StrategyExecutionConstraints) error {
	if order.Side != domain.SideSell || order.Type != domain.OrderTypeLimit || order.ExpiresAt != nil ||
		(order.TimeInForce != domain.TimeInForceFOK && order.TimeInForce != domain.TimeInForceIOC) {
		return fmt.Errorf("order must be a SELL LIMIT FOK or IOC without expires_at")
	}
	if !slices.Contains(constraints.AllowedTimeInForce, order.TimeInForce) {
		return fmt.Errorf("order.time_in_force %s is not in allowed_time_in_force", order.TimeInForce)
	}
	if sign, err := order.Size.Sign(); err != nil || sign <= 0 {
		return fmt.Errorf("order.size must be positive shares")
	}
	if decimalPlaces(order.Size) > constraints.SizeDecimalPlaces {
		return fmt.Errorf("order.size exceeds %d decimal places", constraints.SizeDecimalPlaces)
	}
	if sign, err := order.WorstPrice.Sign(); err != nil || sign <= 0 {
		return fmt.Errorf("order.worst_price must be positive")
	}
	if comparison, err := order.WorstPrice.Compare("1"); err != nil || comparison > 0 {
		return fmt.Errorf("order.worst_price must not exceed one")
	}
	return nil
}

func executionOutcomeID(source domain.MarketSource, conditionID, tokenID string) (string, error) {
	if source.Normalize() != domain.MarketSourceKalshi {
		return "", nil
	}
	prefix := strings.TrimSpace(conditionID) + ":"
	if !strings.HasPrefix(strings.TrimSpace(tokenID), prefix) {
		return "", fmt.Errorf("Kalshi position token does not match its condition")
	}
	outcomeID := strings.ToUpper(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(tokenID), prefix)))
	if outcomeID != "YES" && outcomeID != "NO" {
		return "", fmt.Errorf("Kalshi position token has an invalid outcome")
	}
	return outcomeID, nil
}

// validateStrategyOrder 校验 Strategy Order 的字段和业务约束。
func validateStrategyOrder(order domain.StrategyOrderParams, side domain.Side, book domain.OrderBookSnapshot, constraints domain.StrategyExecutionConstraints) error {
	return validateStrategyOrderForMarket(order, side, book, constraints, domain.MarketSourcePolymarket)
}

// validateStrategyOrderForMarket validates BUY entries against the frozen
// strategy book: the strategy's explicit worst price plus cumulative visible
// depth is the protection boundary, and the live validator repeats that check
// using a fresh official book immediately before placement. SELL exits do not
// pass through here; see validateStrategyExitOrder.
func validateStrategyOrderForMarket(
	order domain.StrategyOrderParams,
	side domain.Side,
	book domain.OrderBookSnapshot,
	constraints domain.StrategyExecutionConstraints,
	marketSource domain.MarketSource,
) error {
	if order.Side != side || order.Type != domain.OrderTypeLimit || order.ExpiresAt != nil ||
		(order.TimeInForce != domain.TimeInForceFOK && order.TimeInForce != domain.TimeInForceIOC) {
		return fmt.Errorf("order must be a %s LIMIT FOK or IOC without expires_at", side)
	}
	if !slices.Contains(constraints.AllowedTimeInForce, order.TimeInForce) {
		return fmt.Errorf("order.time_in_force %s is not in allowed_time_in_force", order.TimeInForce)
	}
	if sign, err := order.Size.Sign(); err != nil || sign <= 0 {
		return fmt.Errorf("order.size must be positive shares")
	}
	if decimalPlaces(order.Size) > constraints.SizeDecimalPlaces {
		return fmt.Errorf("order.size exceeds %d decimal places", constraints.SizeDecimalPlaces)
	}
	effectiveSize := order.Size
	if side == domain.SideBuy {
		var err error
		effectiveSize, err = roundBuyShares(order.Size)
		if err != nil {
			return fmt.Errorf("round BUY order.size: %w", err)
		}
		if sign, err := effectiveSize.Sign(); err != nil || sign <= 0 {
			return fmt.Errorf("BUY order.size rounds below one whole share")
		}
	}
	if !book.MinOrderSize.IsEmpty() {
		if comparison, err := effectiveSize.Compare(book.MinOrderSize); err != nil || comparison < 0 {
			return fmt.Errorf("order.size is below orderbook min_order_size")
		}
	}
	if err := validateStrategyProtectedPrice(order.WorstPrice, side, book); err != nil {
		return err
	}
	levels := book.Asks
	if side == domain.SideSell {
		levels = book.Bids
	}
	availableShares, err := protectedPriceLiquidity(levels, side, order.WorstPrice)
	if err != nil {
		return fmt.Errorf("calculate %s protected-price liquidity: %w", side, err)
	}
	requestedShares, err := effectiveSize.Multiply("1")
	if err != nil {
		return fmt.Errorf("calculate effective %s shares: %w", side, err)
	}
	if venueTimeInForce(order.TimeInForce, side, marketSource) == domain.TimeInForceIOC {
		// IOC takes whatever is inside worst_price and cancels the rest, so the
		// frozen snapshot only has to show some executable depth. The live
		// validator re-measures that depth on the fresh book before placement.
		if availableShares.Sign() <= 0 {
			return fmt.Errorf("%s order has no protected-price liquidity", side)
		}
	} else if requestedShares.Cmp(availableShares) > 0 {
		return fmt.Errorf("%s order.size exceeds protected-price liquidity", side)
	}
	if side == domain.SideBuy {
		notional, err := order.WorstPrice.Multiply(effectiveSize)
		if err != nil {
			return fmt.Errorf("calculate BUY notional: %w", err)
		}
		minimum, err := constraints.MinimumBuyNotional.Multiply("1")
		if err != nil || notional.Cmp(minimum) < 0 {
			return fmt.Errorf("BUY notional is below minimum_buy_notional")
		}
		if rationalDecimalPlaces(notional) > constraints.BuyNotionalDecimals {
			return fmt.Errorf("BUY price*size exceeds %d decimal places", constraints.BuyNotionalDecimals)
		}
	}
	return nil
}

// venueTimeInForce maps the strategy protocol time_in_force to what the
// venue actually executes. Kalshi orders are native IOC. Polymarket BUY entries
// are IOC as well: the CLOB's FOK/FAK BUY is a collateral budget that buys more
// than size shares whenever the book is better than worst_price, whereas the
// emulated IOC (share-denominated GTC limit at worst_price plus an immediate
// cancel of the remainder) buys at most size shares and pays what they cost
// inside the limit. SELL keeps the strategy value unless the strategy itself
// asks for IOC.
func venueTimeInForce(strategy domain.TimeInForce, side domain.Side, marketSource domain.MarketSource) domain.TimeInForce {
	if marketSource.Normalize() == domain.MarketSourceKalshi || side == domain.SideBuy {
		return domain.TimeInForceIOC
	}
	return strategy
}

// validateStrategyProtectedPrice validates only the strategy's explicit limit
// boundary. Trading intentionally does not cap its distance from top-of-book:
// the strategy owns worst_price, while execution still requires a valid tick,
// the executable side of the book, and protected-price liquidity.
func validateStrategyProtectedPrice(
	protectedPrice domain.Decimal,
	side domain.Side,
	book domain.OrderBookSnapshot,
) error {
	if book.TickSize.IsEmpty() {
		return fmt.Errorf("DEPTH_AWARE_LIMIT requires orderbook tick_size")
	}
	if sign, err := book.TickSize.Sign(); err != nil || sign <= 0 {
		return fmt.Errorf("orderbook tick_size must be positive")
	}
	if sign, err := protectedPrice.Sign(); err != nil || sign <= 0 {
		return fmt.Errorf("order.worst_price must be positive")
	}
	if comparison, err := protectedPrice.Compare("1"); err != nil || comparison > 0 {
		return fmt.Errorf("order.worst_price must not exceed one")
	}
	if multiple, err := protectedPrice.IsMultipleOf(book.TickSize); err != nil || !multiple {
		return fmt.Errorf("order.worst_price must be an exact multiple of orderbook tick_size")
	}

	switch side {
	case domain.SideBuy:
		if len(book.Asks) == 0 {
			return fmt.Errorf("BUY price protection requires an ask")
		}
		if comparison, err := protectedPrice.Compare(book.Asks[0].Price); err != nil || comparison < 0 {
			return fmt.Errorf("BUY order.worst_price must be at or above the strategy snapshot best ask")
		}
	case domain.SideSell:
		if len(book.Bids) == 0 {
			return fmt.Errorf("SELL price protection requires a bid")
		}
		if comparison, err := protectedPrice.Compare(book.Bids[0].Price); err != nil || comparison > 0 {
			return fmt.Errorf("SELL order.worst_price must be at or below the strategy snapshot best bid")
		}
	default:
		return fmt.Errorf("unsupported strategy order side %q", side)
	}
	return nil
}

// protectedPriceLiquidity 汇总保护价范围内可由 FOK 限价单成交的可见 shares。
func protectedPriceLiquidity(levels []domain.PriceLevel, side domain.Side, protectedPrice domain.Decimal) (*big.Rat, error) {
	total := new(big.Rat)
	for _, level := range levels {
		comparison, err := level.Price.Compare(protectedPrice)
		if err != nil {
			return nil, err
		}
		executable := side == domain.SideBuy && comparison <= 0 || side == domain.SideSell && comparison >= 0
		if !executable {
			continue
		}
		size, err := level.Size.Multiply("1")
		if err != nil {
			return nil, err
		}
		total.Add(total, size)
	}
	return total, nil
}

// roundBuyShares 使用精确有理数运算将 BUY shares 四舍五入为整数，半数向上。
func roundBuyShares(size domain.Decimal) (domain.Decimal, error) {
	value, err := size.Multiply("1")
	if err != nil {
		return "", err
	}
	quotient, remainder := new(big.Int).QuoRem(value.Num(), value.Denom(), new(big.Int))
	doubleRemainder := new(big.Int).Mul(new(big.Int).Abs(remainder), big.NewInt(2))
	if doubleRemainder.Cmp(value.Denom()) >= 0 {
		if value.Sign() >= 0 {
			quotient.Add(quotient, big.NewInt(1))
		} else {
			quotient.Sub(quotient, big.NewInt(1))
		}
	}
	return domain.Decimal(quotient.String()), nil
}

// decimalPlaces 计算十进制值所需的小数位数。
func decimalPlaces(value domain.Decimal) int {
	text := strings.TrimSpace(value.String())
	if point := strings.IndexByte(text, '.'); point >= 0 {
		return len(strings.TrimRight(text[point+1:], "0"))
	}
	return 0
}

// rationalDecimalPlaces 计算十进制值所需的小数位数。
func rationalDecimalPlaces(value *big.Rat) int {
	denominator := new(big.Int).Set(value.Denom())
	two, five := big.NewInt(2), big.NewInt(5)
	twoCount, fiveCount := 0, 0
	zero := big.NewInt(0)
	for remainder := new(big.Int); ; twoCount++ {
		remainder.Mod(denominator, two)
		if remainder.Cmp(zero) != 0 {
			break
		}
		denominator.Div(denominator, two)
	}
	for remainder := new(big.Int); ; fiveCount++ {
		remainder.Mod(denominator, five)
		if remainder.Cmp(zero) != 0 {
			break
		}
		denominator.Div(denominator, five)
	}
	if denominator.Cmp(big.NewInt(1)) != 0 {
		return math.MaxInt
	}
	return max(twoCount, fiveCount)
}

// validateEvidenceMetrics 校验 Evidence Metrics 的字段和业务约束。
func validateEvidenceMetrics(evidence domain.StrategyEvidence, request domain.StrategyDecisionRequest, tokenID string, requireAll bool) error {
	strategyID := request.Context.Normalize().StrategyID
	for key, value := range evidence.Metrics {
		if strings.TrimSpace(key) == "" {
			return fmt.Errorf("evidence.metrics key must be non-empty")
		}
		if _, err := domain.ParseDecimal(value); err != nil {
			return fmt.Errorf("evidence.metrics.%s must be a decimal string", key)
		}
	}
	if !requireAll {
		return nil
	}
	// The factor metrics are multfactor evidence. A strategy that does not use
	// them (configured strategies such as brier_mid_edge_once) only has to echo
	// the executable ask; any other metric it sends must still be a decimal.
	required := []string{"best_ask"}
	if strategyID == domain.StrategyIDMultfactorV1 || strategyID == domain.StrategyIDMultfactorV2 {
		required = append(required, "near_logdiff_usd", "rel_spread")
	}
	if strategyID == domain.StrategyIDMultfactorV2 {
		required = append(required, "MOM", "MACD_SIGNAL")
	}
	for _, key := range required {
		if _, exists := evidence.Metrics[key]; !exists {
			return fmt.Errorf("SUBMIT requires evidence.metrics.%s", key)
		}
	}
	book, found := strategyBook(request.OrderBooks, tokenID)
	if !found || book.Status != domain.OrderBookStatusOK || len(book.Asks) == 0 ||
		!domain.Decimal(evidence.Metrics["best_ask"]).Equal(book.Asks[0].Price) {
		return fmt.Errorf("evidence.metrics.best_ask must equal the input best ask")
	}
	return nil
}

// inputFailureReason 根据订单簿状态返回强制跳过原因。MOM/MACD 所需历史由策略服务自行读取。
func inputFailureReason(request domain.StrategyDecisionRequest, tokenID string) domain.StrategyReasonCode {
	book, found := strategyBook(request.OrderBooks, tokenID)
	if !found || book.Status != domain.OrderBookStatusOK {
		return domain.StrategyReasonInvalidBook
	}
	return ""
}

// validSkipReason 判断当前业务条件是否成立。
func validSkipReason(reason domain.StrategyReasonCode) bool {
	switch reason {
	case domain.StrategyReasonEdgeTooLow, domain.StrategyReasonSpreadTooWide,
		domain.StrategyReasonLiquidityTooLow, domain.StrategyReasonPriceOutOfRange,
		domain.StrategyReasonHourlyVeto, domain.StrategyReasonFactorWarmup,
		domain.StrategyReasonStaleData, domain.StrategyReasonInvalidBook,
		domain.StrategyReasonOutsideUniverse:
		return true
	default:
		return false
	}
}

// strategyPrediction 按预测标识查找冻结输入中的预测记录。
func strategyPrediction(predictions []domain.Prediction, predictionID string) (domain.Prediction, bool) {
	for _, prediction := range predictions {
		if prediction.PredictionID == predictionID {
			return prediction, true
		}
	}
	return domain.Prediction{}, false
}

// strategyPositionLot 按批次标识查找冻结输入中的持仓批次。
func strategyPositionLot(positions []domain.StrategyPositionLot, lotID string) (domain.StrategyPositionLot, bool) {
	for _, lot := range positions {
		if lot.LotID == lotID {
			return lot, true
		}
	}
	return domain.StrategyPositionLot{}, false
}

// strategyBook 按 token 查找冻结输入中的订单簿快照。
func strategyBook(books []domain.OrderBookSnapshot, tokenID string) (domain.OrderBookSnapshot, bool) {
	for _, book := range books {
		if book.TokenID == tokenID {
			return book, true
		}
	}
	return domain.OrderBookSnapshot{}, false
}

// evaluationKey 根据稳定业务身份生成幂等标识。
func evaluationKey(predictionID, tokenID string) string {
	return predictionID + "\x00" + tokenID
}

// clientOrderID 根据稳定业务身份生成幂等标识。
func clientOrderID(cycleID, decisionID string) string {
	digest := sha256.Sum256([]byte(cycleID + "\x00" + decisionID))
	return "strategy-order-" + hex.EncodeToString(digest[:16])
}

// cycleID 根据稳定业务身份生成幂等标识。
func cycleID(executionContext domain.StrategyExecutionContext, decisionAt time.Time) string {
	return executionContext.ExecutionAccountID + ":" + decisionAt.UTC().Format("20060102T150405Z")
}
