package decisioncycle

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/domain"
)

var runQueueDecisionAt = time.Date(2026, 11, 20, 4, 10, 0, 0, time.UTC)

// queuePrediction is one Sandbox prediction of a model run. Every model and run
// of one market shares the market identity, like the producer.
func queuePrediction(model string, run int, sandbox string, market int, yes float64) domain.Prediction {
	return domain.Prediction{
		PredictionID:  fmt.Sprintf("pred-%s-%d-%s", strings.ReplaceAll(model, " ", "_"), run, sandbox),
		SourceJobID:   fmt.Sprintf("job-%s-%d-%s", strings.ReplaceAll(model, " ", "_"), run, sandbox),
		SandboxID:     sandbox,
		PredictionRun: run,
		MarketID:      fmt.Sprintf("market-%d", market),
		ConditionID:   fmt.Sprintf("condition-%d", market),
		Question:      "Will it happen?",
		Domains:       []string{"World"},
		Outcomes: []domain.PredictionOutcome{
			{Index: 0, Name: "Yes", TokenID: fmt.Sprintf("yes-%d", market), Probability: yes},
			{Index: 1, Name: "No", TokenID: fmt.Sprintf("no-%d", market), Probability: 1 - yes},
		},
		PredictionAsOf: runQueueDecisionAt.Add(-30 * time.Minute),
		CompletedAt:    runQueueDecisionAt.Add(-10 * time.Minute),
		AvailableAt:    runQueueDecisionAt.Add(-9 * time.Minute),
		Model:          domain.PredictionModel{Name: model},
	}
}

func queueBooks(markets ...int) []domain.OrderBookSnapshot {
	books := make([]domain.OrderBookSnapshot, 0, 2*len(markets))
	for _, market := range markets {
		books = append(books, polymarketBooks(runQueueDecisionAt, queuePrediction("any", 1, "s", market, 0.5))...)
	}
	return books
}

type queueFixture struct {
	params    Params
	strategy  *matrixStrategy
	books     *fakeOrderBookSource
	snapshots *fakeOrderBookSnapshotRecorder
	recorder  *fakeRecorder
}

func newQueueFixture(bindings []domain.StrategyExecutionBinding, predictions []domain.Prediction, markets ...int) *queueFixture {
	fixture := &queueFixture{
		strategy:  &matrixStrategy{},
		books:     &fakeOrderBookSource{books: queueBooks(markets...)},
		snapshots: &fakeOrderBookSnapshotRecorder{},
		recorder:  &fakeRecorder{},
	}
	modes := make(map[string]domain.PredictionSourceMode)
	for _, binding := range bindings {
		modes[binding.Normalize().PredictionModelID] = domain.PredictionSourceModeSandbox
	}
	fixture.params = Params{
		PredictionSource: fakePredictionSource{snapshot: domain.PredictionSnapshot{
			SchemaVersion: domain.PredictionSnapshotSchemaVersion, SnapshotID: "predsnap-queue",
			DecisionAt: runQueueDecisionAt, CompletedAfter: runQueueDecisionAt.Add(-3 * time.Hour),
			GeneratedAt: runQueueDecisionAt.Add(time.Second), Predictions: predictions,
		}},
		PositionSource:               accountPositionSource{},
		OrderBookSource:              fixture.books,
		SnapshotRecorder:             fixture.snapshots,
		Strategy:                     fixture.strategy,
		Recorder:                     fixture.recorder,
		Executor:                     &fakeExecutor{},
		SubmitEnabled:                true,
		RequireCompleteModelCoverage: true,
		Bindings:                     bindings,
		PredictionSourceModes:        modes,
		Venue:                        "polymarket-paper",
		Now:                          func() time.Time { return runQueueDecisionAt.Add(5 * time.Second) },
	}
	return fixture
}

func (fixture *queueFixture) run(t *testing.T) RunResult {
	t.Helper()
	service, err := New(fixture.params)
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	result, err := service.Run(context.Background(), runQueueDecisionAt)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	return result
}

func predictionIDs(request domain.StrategyDecisionRequest) string {
	ids := make([]string, 0, len(request.Predictions))
	for _, prediction := range request.Predictions {
		ids = append(ids, prediction.PredictionID)
	}
	return strings.Join(ids, ",")
}

func brierBinding(account, model string, run int) domain.StrategyExecutionBinding {
	return domain.StrategyExecutionBinding{
		PredictionModelID: model, PredictionRun: run, ModelID: model,
		StrategyID: "brier_mid_edge_once", ExecutionAccountID: account,
	}
}

// TestRunGivesEachAccountItsOwnPredictionRun: three runs of one model for one
// Sandbox reach three accounts, each only its own run.
func TestRunGivesEachAccountItsOwnPredictionRun(t *testing.T) {
	predictions := []domain.Prediction{
		queuePrediction("v4.1 flash", 1, "sandbox-1", 1, 0.61),
		queuePrediction("v4.1 flash", 2, "sandbox-1", 1, 0.62),
		queuePrediction("v4.1 flash", 3, "sandbox-1", 1, 0.63),
	}
	fixture := newQueueFixture([]domain.StrategyExecutionBinding{
		brierBinding("main", "v4.1 flash", 1),
		brierBinding("wallet-2", "v4.1 flash", 2),
		brierBinding("wallet-4", "v4.1 flash", 3),
	}, predictions, 1)
	result := fixture.run(t)
	requests := requestsByAccount(fixture.strategy)
	for account, want := range map[string]domain.Prediction{
		"main": predictions[0], "wallet-2": predictions[1], "wallet-4": predictions[2],
	} {
		request := requests[account]
		if predictionIDs(request) != want.PredictionID || request.Predictions[0].Outcomes[0].Probability != want.Outcomes[0].Probability {
			t.Fatalf("%s predictions = %s, want only %s", account, predictionIDs(request), want.PredictionID)
		}
		payload, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(payload), "prediction_run") {
			t.Fatalf("strategy request of %s exposes prediction_run", account)
		}
	}
	for _, run := range result.Runs {
		if run.Error != nil || !run.EntrySubmissionEnabled {
			t.Fatalf("run %s = %#v", run.Context.ExecutionAccountID, run)
		}
	}
}

// TestRunNeverSubstitutesAnotherPredictionRun: an account whose run is missing
// gets no prediction for that market (and is coverage-blocked) instead of
// another run's result; a legacy record without a run is run 1.
func TestRunNeverSubstitutesAnotherPredictionRun(t *testing.T) {
	legacy := queuePrediction("v4.1 flash", 0, "sandbox-1", 1, 0.6)
	second := queuePrediction("v4.1 flash", 2, "sandbox-2", 2, 0.7)
	fixture := newQueueFixture([]domain.StrategyExecutionBinding{
		brierBinding("main", "v4.1 flash", 0),
		brierBinding("wallet-2", "v4.1 flash", 2),
		brierBinding("wallet-4", "v4.1 flash", 3),
	}, []domain.Prediction{legacy, second}, 1, 2)
	result := fixture.run(t)
	requests := requestsByAccount(fixture.strategy)
	if got := predictionIDs(requests["main"]); got != legacy.PredictionID {
		t.Fatalf("main predictions = %s, want the legacy run-1 record", got)
	}
	if got := predictionIDs(requests["wallet-2"]); got != second.PredictionID {
		t.Fatalf("wallet-2 got %s, want its own run even without run 1", got)
	}
	if got := predictionIDs(requests["wallet-4"]); got != "" {
		t.Fatalf("wallet-4 predictions = %s, want none: run 3 is missing", got)
	}
	for _, run := range result.Runs {
		switch run.Context.ExecutionAccountID {
		case "wallet-4":
			if run.EntryBlockReason != domain.StrategyEntryBlockIncompleteModelCoverage {
				t.Fatalf("wallet-4 run = %#v, want coverage-blocked without a substitute", run)
			}
		case "wallet-2":
			if !run.EntrySubmissionEnabled || run.EntryBlockReason != "" {
				t.Fatalf("wallet-2 run = %#v, want its own run enabled", run)
			}
		}
	}
}

func TestRunSandboxAccountsDoNotWaitForOtherModels(t *testing.T) {
	for _, mode := range []string{"active", "sell-only", "paused"} {
		t.Run(mode, func(t *testing.T) {
			pm := queuePrediction("qwen3.8-27b", 1, "sandbox-2", 2, .65)
			fixture := newQueueFixture([]domain.StrategyExecutionBinding{
				brierBinding("wallet-8", flashModel, 1), brierBinding("wallet-9", "qwen3.8-27b", 1),
			}, []domain.Prediction{queuePrediction(flashModel, 1, "sandbox-1", 1, .6), pm}, 1, 2)
			if mode != "active" {
				fixture.params.EntryDisabledAccounts = []string{"wallet-8"}
			}
			if mode == "paused" {
				fixture.params.StrategyDisabledAccounts = []string{"wallet-8"}
			}
			run := runFor(t, fixture.run(t), "wallet-9")
			if run.Error != nil || !run.EntrySubmissionEnabled || predictionIDs(run.Request) != pm.PredictionID || len(run.Request.OrderBooks) != 2 {
				t.Fatalf("missing independent Qwen input: %+v", run)
			}
		})
	}
}

func TestRunKeepsVenueOrderWithoutPredictionDependencies(t *testing.T) {
	bindings := []domain.StrategyExecutionBinding{
		brierBinding("main", "v4.1 flash", 1),
		{PredictionModelID: "v4.1 flash", ModelID: "v4.1 flash", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-7"},
		brierBinding("wallet-1", "qwen3.8-27b", 1),
		brierBinding("wallet-2", "v4.1 flash", 2),
		{PredictionModelID: "qwen3.8-27b", ModelID: "qwen3.8-27b", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-6"},
	}
	fixture := newQueueFixture(bindings, []domain.Prediction{
		// No run-1 Flash results for either strategy.
		queuePrediction("qwen3.8-27b", 1, "sandbox-2", 2, 0.55),
		queuePrediction("v4.1 flash", 2, "sandbox-1", 1, 0.62),
	}, 1, 2)
	fixture.run(t)
	requests := requestsByAccount(fixture.strategy)
	if got := predictionIDs(requests["wallet-2"]); got != "pred-v4.1_flash-2-sandbox-1" {
		t.Fatalf("wallet-2 predictions = %s, want sandbox-1 without waiting for wallet-1", got)
	}
	if got := predictionIDs(requests["wallet-1"]); got != "pred-qwen3.8-27b-1-sandbox-2" {
		t.Fatalf("wallet-1 predictions = %s", got)
	}
	if got := predictionIDs(requests["wallet-6"]); got != "pred-qwen3.8-27b-1-sandbox-2" {
		t.Fatalf("wallet-6 predictions = %s", got)
	}
	// The PM lane ran in configuration order.
	order := make([]string, 0, len(fixture.strategy.requests))
	for _, request := range fixture.strategy.requests {
		order = append(order, request.Context.ExecutionAccountID)
	}
	if got := strings.Join(order, ","); got != "main,wallet-7,wallet-1,wallet-2,wallet-6" {
		t.Fatalf("execution order = %s, want the configuration order", got)
	}
}

// TestRunReplayReusesStoredBooks: a replay of the boundary reuses the input
// frozen by the first attempt, including its books, and captures nothing.
func TestRunReplayReusesStoredBooks(t *testing.T) {
	fixture := newQueueFixture([]domain.StrategyExecutionBinding{
		brierBinding("main", "v4.1 flash", 1),
	}, []domain.Prediction{queuePrediction("v4.1 flash", 1, "sandbox-1", 1, 0.6)}, 1)
	first := fixture.run(t)
	captures := len(fixture.books.calls)
	// The venue now shows different books; the replay must not see them.
	fixture.books.books[0].Bids = []domain.PriceLevel{{Price: "0.30", Size: "1"}}
	second := fixture.run(t)
	if len(fixture.books.calls) != captures || len(fixture.snapshots.batches) != 1 {
		t.Fatalf("replay captured books: captures %d->%d, batches %d", captures, len(fixture.books.calls), len(fixture.snapshots.batches))
	}
	if second.Runs[0].Request.InputID != first.Runs[0].Request.InputID ||
		second.Runs[0].Request.OrderBooks[0].Bids[0].Price != "0.48" {
		t.Fatalf("replayed input = %#v, want the stored input and books", second.Runs[0].Request)
	}
}

// TestRunProductionTopologyWithoutRunsKeepsEveryPrediction: the current five
// accounts without prediction_run, in the new configuration order, get every
// prediction they got before, and each
// account captures only its own books.
func TestRunProductionTopologyWithoutRunsKeepsEveryPrediction(t *testing.T) {
	bindings := []domain.StrategyExecutionBinding{
		{PredictionModelID: "v4.1 flash", ModelID: "v4.1 flash", StrategyID: "brier_mid_edge_once", ExecutionAccountID: "main"},
		{PredictionModelID: "v4.1 flash", ModelID: "v4.1 flash", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-7"},
		{PredictionModelID: "qwen3.8-27b", ModelID: "qwen3.8-27b", StrategyID: "brier_mid_edge_once", ExecutionAccountID: "wallet-1"},
		{PredictionModelID: "qwen3.8-27b", ModelID: "qwen3.8-27b", StrategyID: domain.StrategyIDMultfactorV2, ExecutionAccountID: "wallet-6"},
	}
	predictions := []domain.Prediction{
		queuePrediction("v4.1 flash", 0, "sandbox-1", 1, 0.6),
		queuePrediction("v4.1 flash", 0, "sandbox-2", 2, 0.6),
		queuePrediction("qwen3.8-27b", 0, "sandbox-1", 1, 0.55),
		queuePrediction("qwen3.8-27b", 0, "sandbox-2", 2, 0.65),
	}
	fixture := newQueueFixture(bindings, predictions, 1, 2)
	result := fixture.run(t)
	requests := requestsByAccount(fixture.strategy)
	for _, binding := range bindings {
		binding.PredictionSourceMode = domain.PredictionSourceModeSandbox
		want := predictionsForBinding(predictions, binding.Normalize())
		request := requests[binding.ExecutionAccountID]
		if len(request.Predictions) != 2 || len(want) != 2 {
			t.Fatalf("%s predictions = %s, want both Sandboxes", binding.ExecutionAccountID, predictionIDs(request))
		}
		if len(request.OrderBooks) != 4 {
			t.Fatalf("%s books = %d, want its four tokens", binding.ExecutionAccountID, len(request.OrderBooks))
		}
	}
	for _, run := range result.Runs {
		if run.Error != nil || !run.EntrySubmissionEnabled {
			t.Fatalf("run %s = %#v", run.Context.ExecutionAccountID, run)
		}
	}
	if len(fixture.snapshots.batches) != len(bindings) {
		t.Fatalf("batches = %d, want one per account", len(fixture.snapshots.batches))
	}
}

// TestOrderBookSnapshotBatchIdentityIncludesAccount: two accounts that
// captured identical books still get distinct snapshot_set_id values, so their
// batches never collide on the unique set id.
func TestOrderBookSnapshotBatchIdentityIncludesAccount(t *testing.T) {
	books, err := alignBooks(
		[]domain.BookTarget{{MarketID: "market-1", ConditionID: "condition-1", OutcomeIndex: 0, TokenID: "yes-1"},
			{MarketID: "market-1", ConditionID: "condition-1", OutcomeIndex: 1, TokenID: "no-1"}},
		queueBooks(1), runQueueDecisionAt,
	)
	if err != nil {
		t.Fatal(err)
	}
	first, err := domain.NewOrderBookSnapshotBatch(runQueueDecisionAt, "main", "predsnap-1", len(books), books)
	if err != nil {
		t.Fatal(err)
	}
	second, err := domain.NewOrderBookSnapshotBatch(runQueueDecisionAt, "wallet-1", "predsnap-1", len(books), books)
	if err != nil {
		t.Fatal(err)
	}
	if first.SnapshotSetID == second.SnapshotSetID {
		t.Fatalf("identical books of two accounts share snapshot_set_id %s", first.SnapshotSetID)
	}
	again, err := domain.NewOrderBookSnapshotBatch(runQueueDecisionAt, "main", "predsnap-1", len(books), books)
	if err != nil || again.SnapshotSetID != first.SnapshotSetID {
		t.Fatalf("snapshot_set_id is not deterministic: %v", err)
	}
}

const (
	flashModel = "v4.1 flash"
	astraModel = "Astra 6.3 Persistent"
)

func onlineQueue(predictions []domain.Prediction) *queueFixture {
	fixture := newQueueFixture([]domain.StrategyExecutionBinding{
		brierBinding("wallet-8", flashModel, 1),
		brierBinding("wallet-9", "qwen3.8-27b", 1),
		brierBinding("wallet-2", astraModel, 1),
		brierBinding("wallet-3", flashModel, 1),
	}, predictions, 1)
	fixture.params.PredictionSourceModes = nil
	for i := range fixture.params.Bindings {
		mode := domain.PredictionSourceModeSandbox
		if i >= 2 {
			mode = domain.PredictionSourceModeDirect
		}
		fixture.params.Bindings[i].PredictionSourceMode = mode
	}
	fixture.params.SubmitEnabled = false
	fixture.params.Executor = nil
	return fixture
}

func onlineRound() (domain.Prediction, domain.Prediction, domain.Prediction) {
	leader := queuePrediction(flashModel, 1, "sandbox-1", 1, .6)
	astra := queuePrediction(astraModel, 1, "", 1, .72)
	online := queuePrediction(flashModel, 1, "", 1, .62)
	leader.GenerationID, astra.GenerationID, online.GenerationID = 101, 101, 101
	leader.PredictionAsOf = leader.PredictionAsOf.Add(12 * time.Minute)
	return leader, astra, online
}

func TestRunDirectAccountsDoNotWaitForSandbox(t *testing.T) {
	leader, astra, online := onlineRound()
	for _, tc := range []struct {
		name   string
		change func(*domain.Prediction)
	}{
		{"another round", func(p *domain.Prediction) { p.GenerationID++ }},
		{"missing generation", func(p *domain.Prediction) { p.GenerationID = 0 }},
		{"different run", func(p *domain.Prediction) { p.PredictionRun = 2 }},
		{"expired sandbox", func(p *domain.Prediction) { p.PredictionAsOf = runQueueDecisionAt.Add(-4 * time.Hour) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := leader
			tc.change(&l)
			got := onlineQueue([]domain.Prediction{l, astra, online}).run(t)
			for account, want := range map[string]domain.Prediction{"wallet-2": astra, "wallet-3": online} {
				run := runFor(t, got, account)
				if run.Error != nil || predictionIDs(run.Request) != want.PredictionID || len(run.Request.OrderBooks) != 2 {
					t.Fatal(account, run)
				}
			}
		})
	}
	t.Run("own source and expiry", func(t *testing.T) {
		wrong := astra
		wrong.SandboxID = "sandbox-1"
		expired := online
		expired.PredictionAsOf = runQueueDecisionAt.Add(-3*time.Hour - time.Second)
		result := onlineQueue([]domain.Prediction{leader, wrong, expired}).run(t)
		for _, account := range []string{"wallet-2", "wallet-3"} {
			if run := runFor(t, result, account); len(run.Request.Predictions) != 0 || run.EntrySubmissionEnabled {
				t.Fatalf("%s used wrong source or stale result: %+v", account, run)
			}
		}
	})
	t.Run("each account selects its latest fresh revision", func(t *testing.T) {
		newer := leader
		newer.GenerationID++
		newer.PredictionID, newer.SandboxID = "newer", "sandbox-2"
		newer.PredictionAsOf = leader.PredictionAsOf.Add(time.Minute)
		qwen := queuePrediction("qwen3.8-27b", 1, "sandbox-1", 1, .65)
		for account, follower := range map[string]domain.Prediction{"wallet-2": astra, "wallet-3": online} {
			result := onlineQueue([]domain.Prediction{leader, newer, qwen, follower}).run(t)
			for id, p := range map[string]domain.Prediction{"wallet-8": newer, "wallet-9": qwen, account: follower} {
				if run := runFor(t, result, id); predictionIDs(run.Request) != p.PredictionID {
					t.Fatalf("unexpected %s inputs: %+v", id, run)
				}
			}
		}
	})
	t.Run("no other predictions required", func(t *testing.T) {
		for account, p := range map[string]domain.Prediction{"wallet-2": astra, "wallet-3": online, "wallet-9": queuePrediction("qwen3.8-27b", 1, "sandbox-1", 1, .65)} {
			f := onlineQueue([]domain.Prediction{p})
			got := f.run(t)
			if predictionIDs(runFor(t, got, account).Request) != p.PredictionID || len(runFor(t, got, "wallet-8").Request.Predictions) != 0 {
				t.Fatal("channel or account crossed", account)
			}
		}
	})
	t.Run("no predictions still allows exits", func(t *testing.T) {
		fixture := onlineQueue(nil)
		fixture.params.Strategy = &exitStrategy{}
		fixture.params.PositionSource = accountPositionSource{"wallet-2": {isolationLot("wallet-2", "old-lot", "market-1", "condition-1", "yes-1", 0)}}
		run := runFor(t, fixture.run(t), "wallet-2")
		if len(run.Request.Predictions) != 0 || len(run.Request.Positions) != 1 || len(run.Request.OrderBooks) != 1 || len(run.Response.Exits) != 1 || run.OrderSubmissionEnabled {
			t.Fatalf("lost or submitted an exit: %+v", run)
		}
	})
}

func TestDirectDifferentAsOfTimesAreIndependent(t *testing.T) {
	l, f, _ := onlineRound()
	l.SandboxID = ""
	fixture := onlineQueue([]domain.Prediction{l, f})
	fixture.params.Bindings[0].PredictionSourceMode = domain.PredictionSourceModeDirect
	run := runFor(t, fixture.run(t), "wallet-2")
	if predictionIDs(run.Request) != f.PredictionID {
		t.Fatalf("unexpected direct input: %+v", run)
	}
}

func TestFrozenInputsRecheckAccountChannelRunAndAvailability(t *testing.T) {
	leader, _, liang := onlineRound()
	for _, tc := range []struct {
		name    string
		current []domain.Prediction
		mutate  func(*domain.Prediction)
	}{
		{"same model wrong channel", []domain.Prediction{leader, liang}, func(p *domain.Prediction) { p.SandboxID = "old-sandbox" }},
		{"old run without wire metadata", []domain.Prediction{leader, liang}, func(p *domain.Prediction) { p.PredictionID = "old-run-2"; p.PredictionRun = 0 }},
		{"explicit wrong run", []domain.Prediction{leader, liang}, func(p *domain.Prediction) { p.PredictionRun = 2 }},
		{"own result missing", []domain.Prediction{leader}, func(p *domain.Prediction) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := onlineQueue(tc.current)
			fixture.params.SubmitEnabled = true
			fixture.params.Executor = &fakeExecutor{}
			old := liang
			tc.mutate(&old)
			b := fixture.params.Bindings[3].Context()
			request, err := (domain.StrategyDecisionRequestParams{
				CycleID: cycleID(b, runQueueDecisionAt), Context: b, DecisionAt: runQueueDecisionAt, GeneratedAt: runQueueDecisionAt.Add(time.Second),
				PredictionSnapshotID: "predsnap-original", Predictions: []domain.Prediction{old}, OrderBooks: queueBooks(1),
			}).Build()
			if err != nil {
				t.Fatal(err)
			}
			fixture.recorder.inputs = map[string]domain.StrategyDecisionRequest{request.CycleID: request}
			run := runFor(t, fixture.run(t), "wallet-3")
			if !run.NotRun || run.EntrySubmissionEnabled || len(run.Intents) != 0 {
				t.Fatalf("frozen entry escaped: %+v", run)
			}
			if _, called := requestsByAccount(fixture.strategy)["wallet-3"]; called {
				t.Fatal("stale buy-only input reached strategy")
			}
		})
	}
}

func TestFrozenMissingOwnPredictionAllowsOnlyExit(t *testing.T) {
	leader, _, liang := onlineRound()
	seed := onlineQueue([]domain.Prediction{leader, liang})
	seed.params.Strategy = &exitStrategy{}
	seed.params.PositionSource = accountPositionSource{"wallet-3": {isolationLot("wallet-3", "lot-3", "market-1", "condition-1", "yes-1", 0)}}
	frozen := runFor(t, seed.run(t), "wallet-3").Request
	restart := onlineQueue(nil)
	restart.recorder.inputs = map[string]domain.StrategyDecisionRequest{frozen.CycleID: frozen}
	restart.params.Strategy = &coverageBuyExitStrategy{}
	run := runFor(t, restart.run(t), "wallet-3")
	if run.EntrySubmissionEnabled || len(run.Intents) != 1 || run.Intents[0].Intent.Side != domain.SideSell || !run.Intents[0].SubmissionDisabled {
		t.Fatalf("bad exit-only replay: %+v", run)
	}
}

func TestCrossSourceConditionConflictIsolatesDirectWithoutOlderFallback(t *testing.T) {
	leader, astra, liang := onlineRound()
	older := astra
	older.PredictionID = "old-astra"
	older.PredictionAsOf = older.PredictionAsOf.Add(-time.Minute)
	astra.ConditionID = "wrong"
	result := onlineQueue([]domain.Prediction{leader, astra, older, liang}).run(t)
	if len(runFor(t, result, "wallet-2").Request.Predictions) != 0 || predictionIDs(runFor(t, result, "wallet-3").Request) != liang.PredictionID || predictionIDs(runFor(t, result, "wallet-8").Request) != leader.PredictionID {
		t.Fatalf("incorrect account isolation: %+v", result)
	}
	// Same-channel identity conflicts remain a malformed snapshot.
	qwen := queuePrediction("qwen3.8-27b", 1, "sandbox-1", 1, .61)
	qwen.ConditionID = "wrong"
	fixture := onlineQueue([]domain.Prediction{leader, qwen, astra, liang})
	service, err := New(fixture.params)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Run(t.Context(), runQueueDecisionAt); err == nil || !strings.Contains(err.Error(), "conflicting market identity") {
		t.Fatalf("same-source conflict: %v", err)
	}
}

func TestNoWaitingConfigurationOrderAndOwnCoverage(t *testing.T) {
	_, astra, flashDirect := onlineRound()
	qwen := queuePrediction("qwen3.8-27b", 1, "qwen-only", 1, .69)
	for _, order := range [][]string{
		{"wallet-7", "wallet-6", "wallet-8", "wallet-9", "wallet-2", "wallet-3"},
		{"wallet-7", "wallet-8", "wallet-6", "wallet-9", "wallet-2", "wallet-3"},
		{"wallet-3", "wallet-2", "wallet-9", "wallet-8", "wallet-6", "wallet-7"},
	} {
		f := onlineQueue([]domain.Prediction{astra, flashDirect, qwen})
		accounts := map[string]domain.StrategyExecutionBinding{}
		for _, b := range f.params.Bindings {
			accounts[b.ExecutionAccountID] = b
		}
		for id, peer := range map[string]string{"wallet-7": "wallet-8", "wallet-6": "wallet-9"} {
			b := accounts[peer]
			b.ExecutionAccountID = id
			b.StrategyID = domain.StrategyIDMultfactorV2
			accounts[id] = b
		}
		f.params.Bindings = nil
		for _, id := range order {
			f.params.Bindings = append(f.params.Bindings, accounts[id])
		}
		got := f.run(t)
		if len(f.strategy.requests) != len(order) {
			t.Fatal("incomplete account list")
		}
		own := map[string]string{"wallet-2": astra.PredictionID, "wallet-3": flashDirect.PredictionID, "wallet-6": qwen.PredictionID, "wallet-9": qwen.PredictionID}
		for i, id := range order {
			r := runFor(t, got, id)
			if f.strategy.requests[i].Context.ExecutionAccountID != id || predictionIDs(r.Request) != own[id] || r.OrderSubmissionEnabled || len(r.Intents) > 0 {
				t.Fatalf("%v: account %s received wrong input or order: %+v", order, id, r)
			}
			if (own[id] == "") != (r.EntryBlockReason == domain.StrategyEntryBlockIncompleteModelCoverage) {
				t.Fatalf("coverage of %s: %s", id, r.EntryBlockReason)
			}
		}
	}
}

func TestIndependentEntryReplayDoesNotPopulateFrozenEmptyRequest(t *testing.T) {
	_, _, direct := onlineRound()
	first := onlineQueue(nil)
	frozen := runFor(t, first.run(t), "wallet-3").Request
	retry := onlineQueue([]domain.Prediction{direct})
	retry.recorder.inputs = map[string]domain.StrategyDecisionRequest{frozen.CycleID: frozen}
	got := runFor(t, retry.run(t), "wallet-3")
	if got.EntrySubmissionEnabled || !got.NotRun || got.Request.InputID != frozen.InputID || len(got.Request.Predictions) != 0 || len(got.Intents) != 0 {
		t.Fatalf("replay added a trade to a frozen boundary: %+v", got)
	}
}
