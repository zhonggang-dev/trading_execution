package tradingmonitor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/domain"
	"github.com/UniPat-AI/trading_execution/internal/service/decisionrunner"
	pm "github.com/UniPat-AI/trading_execution/internal/service/pipelinemonitor"
)

type predictionFixture struct {
	snapshot domain.PredictionSnapshot
	err      error
}

func (f predictionFixture) Snapshot(context.Context, time.Time, time.Duration) (domain.PredictionSnapshot, error) {
	return f.snapshot, f.err
}

type evidenceFixture struct {
	checks []pm.Check
	err    error
	calls  *int
}

func (f evidenceFixture) Observe(context.Context, time.Time, []Binding) ([]pm.Check, error) {
	if f.calls != nil {
		*f.calls++
	}
	return f.checks, f.err
}

var testNow = time.Date(2026, 10, 30, 0, 30, 0, 0, time.UTC)

func fixtureParams() Params {
	return Params{Enabled: true, SubmissionEnabled: true, StartedAt: testNow.Add(-time.Hour), Interval: 10 * time.Minute, MaxStartLateness: 30 * time.Second, CycleTimeout: 8 * time.Minute, PredictionLookback: 3 * time.Hour,
		Bindings:    []Binding{{StrategyExecutionBinding: domain.StrategyExecutionBinding{PredictionModelID: "source-model", ModelID: "logical-model", StrategyID: "strategy-a", ExecutionAccountID: "account-a"}}},
		SourceModes: map[string]domain.PredictionSourceMode{"source-model": domain.PredictionSourceModeSandbox},
		RunnerSnapshot: func() decisionrunner.Status {
			return decisionrunner.Status{LoopStarted: true, LoopRunning: true, NextDueAt: testNow.Add(10 * time.Minute), LastStartedAt: testNow.Add(-time.Minute), LastCompletedAt: testNow.Add(-30 * time.Second), LastSucceededAt: testNow.Add(-30 * time.Second)}
		},
		HeartbeatCheck: func(context.Context, string) error { return nil }, ReconciliationCheck: func(context.Context, string) error { return nil }, Evidence: evidenceFixture{},
		Predictions: predictionFixture{snapshot: domain.PredictionSnapshot{SnapshotID: "snapshot-a", Predictions: []domain.Prediction{validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-time.Hour))}}},
	}
}

func validPrediction(market string, source domain.MarketSource, at time.Time) domain.Prediction {
	return domain.Prediction{PredictionID: "pred-" + market, SandboxID: "sandbox-" + market, MarketID: market, ConditionID: "condition-" + market, MarketSource: source, Model: domain.PredictionModel{Name: "source-model"}, PredictionAsOf: at, CompletedAt: at.Add(time.Minute), AvailableAt: at.Add(2 * time.Minute), Outcomes: []domain.PredictionOutcome{{Index: 0, Name: "Yes", TokenID: "yes-" + market, Probability: .6}, {Index: 1, Name: "No", TokenID: "no-" + market, Probability: .4}}}
}

func collect(t *testing.T, p Params) []pm.Check {
	t.Helper()
	c, e := New(p)
	if e != nil {
		t.Fatal(e)
	}
	checks, e := c.Collect(context.Background(), testNow)
	if e != nil {
		t.Fatal(e)
	}
	return checks
}
func find(t *testing.T, checks []pm.Check, id, scope string) pm.Check {
	t.Helper()
	for _, c := range checks {
		if c.ID == id && (scope == "" || c.Scope == scope) {
			return c
		}
	}
	t.Fatalf("missing %s %s", id, scope)
	return pm.Check{}
}

func TestNoOrderAndNoDirectManifestAreNotBusinessFailure(t *testing.T) {
	p := fixtureParams()
	checks := collect(t, p)
	for _, c := range checks {
		if c.Status == pm.Warning || c.Status == pm.Critical || c.Status == pm.Unknown {
			t.Fatalf("unexpected alert: %+v", c)
		}
	}
	check := find(t, checks, "prediction.coverage", p.Bindings[0].Scope())
	if check.Evidence["effective_markets"] != "1" {
		t.Fatal(check)
	}
}

func TestPredictionCoverageUsesProductionSourceAndFreshness(t *testing.T) {
	for _, tc := range []struct {
		name string
		p    domain.Prediction
	}{
		{"wrong-source", func() domain.Prediction {
			p := validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-time.Hour))
			p.SandboxID = ""
			return p
		}()},
		{"expired-as-of", validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-4*time.Hour))},
		{"ended", func() domain.Prediction {
			p := validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-time.Hour))
			at := testNow
			p.EndAt = &at
			return p
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fixtureParams()
			p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: []domain.Prediction{tc.p}}}
			check := find(t, collect(t, p), "prediction.coverage", p.Bindings[0].Scope())
			if check.Status != pm.Suppressed || check.Evidence["effective_markets"] != "0" {
				t.Fatal(check)
			}
		})
	}
}

func TestSandboxInputExpiryIsDiagnosticOnly(t *testing.T) {
	p := fixtureParams()
	p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: []domain.Prediction{validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-170*time.Minute))}}}
	check := find(t, collect(t, p), "prediction.coverage", p.Bindings[0].Scope())
	if check.Status != pm.Suppressed || check.Evidence["effective_markets"] != "1" || check.Evidence["last_input_expires_at"] == "unknown" {
		t.Fatal(check)
	}
}

func TestDirectCoverageStillAlertsForMissingAndExpiringInputs(t *testing.T) {
	for _, tc := range []struct {
		name string
		age  time.Duration
		want string
	}{
		{name: "empty", want: pm.Critical},
		{name: "expired", age: 4 * time.Hour, want: pm.Critical},
		{name: "expiring", age: 170 * time.Minute, want: pm.Warning},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fixtureParams()
			p.SourceModes["source-model"] = domain.PredictionSourceModeDirect
			var predictions []domain.Prediction
			if tc.age != 0 {
				prediction := validPrediction("direct-a", domain.MarketSourcePolymarket, testNow.Add(-tc.age))
				prediction.SandboxID = ""
				predictions = append(predictions, prediction)
			}
			p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: predictions}}
			if check := find(t, collect(t, p), "prediction.coverage", p.Bindings[0].Scope()); check.Status != tc.want {
				t.Fatalf("DIRECT coverage=%+v, want=%s", check, tc.want)
			}
		})
	}
}

func TestSandboxNormalGapsDoNotSendNotifications(t *testing.T) {
	for _, age := range []time.Duration{0, 170 * time.Minute, 4 * time.Hour} {
		t.Run(age.String(), func(t *testing.T) {
			p := fixtureParams()
			var predictions []domain.Prediction
			if age != 0 {
				predictions = append(predictions, validPrediction("sandbox-a", domain.MarketSourcePolymarket, testNow.Add(-age)))
			}
			p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: predictions}}
			collector, err := New(p)
			if err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); io.WriteString(w, `{"code":0}`) }))
			defer server.Close()
			cfg, err := pm.LoadConfig(func(string) string { return "" })
			if err != nil {
				t.Fatal(err)
			}
			cfg.Enabled = true
			cfg.WebhookURL = server.URL
			cfg.StatePath = filepath.Join(t.TempDir(), "alerts.json")
			monitor, err := pm.Build(pm.BuildParams{Config: cfg, Component: "trading-execution", Now: func() time.Time { return testNow }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Collector: collector})
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := monitor.Refresh(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if check := find(t, snapshot.Checks, "prediction.coverage", p.Bindings[0].Scope()); check.Status != pm.Suppressed {
				t.Fatal(check)
			}
			if calls.Load() != 0 {
				t.Fatalf("normal SANDBOX batch gap sent %d notifications", calls.Load())
			}
		})
	}
}

func TestInvalidPredictionSourceModeRemainsAnObservationFailure(t *testing.T) {
	for _, mode := range []domain.PredictionSourceMode{"", "INVALID"} {
		t.Run(string(mode), func(t *testing.T) {
			p := fixtureParams()
			p.SourceModes["source-model"] = mode
			p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{}}
			checks := collect(t, p)
			if c := find(t, checks, "prediction.observation", "engine"); c.Status != pm.Unknown {
				t.Fatalf("invalid source was masked by an empty batch: %+v", c)
			}
			for _, c := range checks {
				if c.ID == "prediction.coverage" {
					t.Fatalf("unknown source became normal empty coverage: %+v", c)
				}
			}
		})
	}
}

func TestDiagnosticSuppressionDoesNotSendFalseRecovery(t *testing.T) {
	p := fixtureParams()
	p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{}}
	evidence := []pm.Check{
		{ID: "account.authorization", Scope: "kalshi:main", Status: pm.Critical, Summary: "账户缺少必需授权或控制记录"},
		{ID: "account.risk_state", Scope: "kalshi:main", Status: pm.Unknown, Summary: "账户对账有效期政策不可读"},
		{ID: "market.reconciliation_issues", Scope: "main", Status: pm.Warning, Summary: "部分市场存在未解决对账门禁"},
	}
	p.Evidence = evidenceFixture{checks: evidence}
	collector, err := New(p)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); io.WriteString(w, `{"code":0}`) }))
	defer server.Close()
	cfg, err := pm.LoadConfig(func(string) string { return "" })
	if err != nil {
		t.Fatal(err)
	}
	cfg.Enabled = true
	cfg.WebhookURL = server.URL
	cfg.StatePath = filepath.Join(t.TempDir(), "alerts.json")
	monitor, err := pm.Build(pm.BuildParams{Config: cfg, Component: "trading-execution", Now: func() time.Time { return testNow }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Collector: collector})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := monitor.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("previously reported faults did not establish delivered state: %d", calls.Load())
	}
	for i := range evidence {
		evidence[i].Status = pm.Suppressed
		evidence[i].Summary = "仅诊断或不适用"
	}
	snapshot, err := monitor.Refresh(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("diagnostic suppression sent a false recovery: %d notifications", calls.Load())
	}
	for _, previous := range evidence {
		if c := find(t, snapshot.Checks, previous.ID, previous.Scope); c.Status != pm.Suppressed {
			t.Fatal(c)
		}
	}
}

func kalshiBinding() Binding {
	return Binding{StrategyExecutionBinding: domain.StrategyExecutionBinding{PredictionModelID: "source-model", ModelID: "source-model",
		StrategyID: "strategy-a", ExecutionAccountID: "kalshi:account-a", MarketSource: domain.MarketSourceKalshi}}
}

func TestExpectedMissingVenueIsNotHiddenByOtherVenue(t *testing.T) {
	p := fixtureParams()
	p.Bindings = append(p.Bindings, kalshiBinding())
	p.SourceModes["source-model"] = domain.PredictionSourceModeDirect
	poly := validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-time.Hour))
	poly.SandboxID = ""
	pending := domain.PredictionExpectation{PredictionID: "direct-kalshi", PredictionModelID: "source-model", MarketID: "kalshi-a", MarketSource: domain.MarketSourceKalshi, Status: domain.PredictionExpectationPending, TaskAvailableAt: testNow.Add(-time.Hour), PredictionAsOf: testNow.Add(-time.Hour)}
	p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: []domain.Prediction{poly}, ExpectedPredictions: []domain.PredictionExpectation{pending}}}
	checks := collect(t, p)
	if check := find(t, checks, "prediction.coverage", p.Bindings[0].Scope()); check.Status != pm.Healthy {
		t.Fatal(check)
	}
	if check := find(t, checks, "prediction.venue", "KALSHI/"+p.Bindings[1].Scope()); check.Status != pm.Critical || check.Evidence["pending_direct_tasks"] != "1" {
		t.Fatal(check)
	}
	// The Polymarket account does not trade Kalshi, so Kalshi tasks are not its concern.
	if check := find(t, checks, "prediction.venue", "KALSHI/"+p.Bindings[0].Scope()); check.Status != pm.Suppressed {
		t.Fatal(check)
	}
	pending.TaskAvailableAt = testNow.Add(-time.Minute)
	p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: []domain.Prediction{poly}, ExpectedPredictions: []domain.PredictionExpectation{pending}}}
	if check := find(t, collect(t, p), "prediction.venue", "KALSHI/"+p.Bindings[1].Scope()); check.Status != pm.Suppressed {
		t.Fatal(check)
	}
}

// TestBindingCountsOnlyItsOwnVenue: each execution account trades one venue,
// so its coverage counts only that venue's predictions.
func TestBindingCountsOnlyItsOwnVenue(t *testing.T) {
	p := fixtureParams()
	p.Bindings = append(p.Bindings, kalshiBinding())
	p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: []domain.Prediction{
		validPrediction("kalshi-a", domain.MarketSourceKalshi, testNow.Add(-time.Hour)),
		validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-time.Hour)),
	}}}
	checks := collect(t, p)
	if c := find(t, checks, "prediction.coverage", p.Bindings[0].Scope()); c.Status != pm.Healthy ||
		c.Evidence["polymarket_markets"] != "1" || c.Evidence["kalshi_markets"] != "0" {
		t.Fatal(c)
	}
	if c := find(t, checks, "prediction.coverage", p.Bindings[1].Scope()); c.Status != pm.Healthy ||
		c.Evidence["polymarket_markets"] != "0" || c.Evidence["kalshi_markets"] != "1" {
		t.Fatal(c)
	}
}

// TestKalshiAccountSkipsPolymarketRuntimeGates: the reconciliation runner and
// CLOB heartbeat are Polymarket-only and must not be asked about kalshi:*.
func TestKalshiAccountSkipsPolymarketRuntimeGates(t *testing.T) {
	p := fixtureParams()
	p.Bindings = []Binding{kalshiBinding()}
	p.HeartbeatCheck = func(context.Context, string) error { return errors.New("unknown Polymarket account") }
	p.ReconciliationCheck = p.HeartbeatCheck
	checks := collect(t, p)
	for _, id := range []string{"account.reconciliation", "account.heartbeat"} {
		if c := find(t, checks, id, "KALSHI/"+p.Bindings[0].Scope()); c.Status != pm.Suppressed {
			t.Fatal(c)
		}
	}
}

func TestIntentionalDisabledBindingDoesNotRequirePredictions(t *testing.T) {
	p := fixtureParams()
	p.Bindings[0].StrategyDisabled = true
	p.Predictions = predictionFixture{err: errors.New("must not be read")}
	calls := 0
	p.Evidence = evidenceFixture{calls: &calls}
	checks := collect(t, p)
	if calls != 0 {
		t.Fatal("read evidence for disabled binding")
	}
	for _, c := range checks {
		if c.Status == pm.Critical || c.Status == pm.Warning {
			t.Fatal(c)
		}
	}
	p = fixtureParams()
	p.Bindings[0].EntryDisabled = true
	p.Predictions = predictionFixture{err: errors.New("sell-only route must not request prediction source")}
	if c := find(t, collect(t, p), "prediction.coverage", p.Bindings[0].Scope()); c.Status != pm.Suppressed {
		t.Fatal(c)
	}
}

func TestAccountLocalReadinessDoesNotBlockOtherAccounts(t *testing.T) {
	p := fixtureParams()
	b := p.Bindings[0]
	b.ExecutionAccountID = "account-b"
	p.Bindings = append(p.Bindings, b)
	p.ReconciliationCheck = func(_ context.Context, id string) error {
		if id == "account-a" {
			return errors.New("account-wide issue")
		}
		return nil
	}
	checks := collect(t, p)
	if c := find(t, checks, "account.reconciliation", "POLYMARKET/"+p.Bindings[0].Scope()); c.Status != pm.Critical {
		t.Fatal(c)
	}
	if c := find(t, checks, "account.reconciliation", "POLYMARKET/"+p.Bindings[1].Scope()); c.Status != pm.Healthy {
		t.Fatal(c)
	}
}

func TestObservationFailureDoesNotPretendEmptySuccessfulInput(t *testing.T) {
	p := fixtureParams()
	p.Predictions = predictionFixture{err: errors.New("Authorization: Bearer secret https://secret.example")}
	p.Evidence = evidenceFixture{err: errors.New("database failed")}
	checks := collect(t, p)
	if c := find(t, checks, "prediction.observation", ""); c.Status != pm.Unknown {
		t.Fatal(c)
	}
	if c := find(t, checks, "trading.database", ""); c.Status != pm.Unknown {
		t.Fatal(c)
	}
	for _, c := range checks {
		if strings.Contains(c.Details, "secret") || c.ID == "prediction.coverage" {
			t.Fatal(c)
		}
	}
}

func TestSchedulerChecksMissedWindowAndTimeout(t *testing.T) {
	for _, tc := range []struct {
		name string
		s    decisionrunner.Status
	}{
		{"stopped", decisionrunner.Status{}},
		{"missed", decisionrunner.Status{LoopStarted: true, LoopRunning: true, NextDueAt: testNow.Add(-time.Minute)}},
		{"timeout", decisionrunner.Status{LoopStarted: true, LoopRunning: true, InFlight: true, LastStartedAt: testNow.Add(-9 * time.Minute)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fixtureParams()
			p.RunnerSnapshot = func() decisionrunner.Status { return tc.s }
			if c := find(t, collect(t, p), "decision.schedule", ""); c.Status != pm.Critical {
				t.Fatal(c)
			}
		})
	}
}

func TestSchedulerInitialGraceAndActionableFailuresNotifyCorrectly(t *testing.T) {
	for _, tc := range []struct {
		name          string
		status        decisionrunner.Status
		want          string
		notifications int64
	}{
		{name: "waiting-first-future-boundary", status: decisionrunner.Status{LoopStarted: true, LoopRunning: true, NextDueAt: testNow.Add(time.Minute)}, want: pm.Suppressed},
		{name: "within-first-start-lateness-grace", status: decisionrunner.Status{LoopStarted: true, LoopRunning: true, NextDueAt: testNow.Add(-10 * time.Second)}, want: pm.Suppressed},
		{name: "first-inflight-within-budget", status: decisionrunner.Status{LoopStarted: true, LoopRunning: true, InFlight: true, LastStartedAt: testNow.Add(-time.Minute)}, want: pm.Suppressed},
		{name: "stopped-with-future-boundary", status: decisionrunner.Status{LoopStarted: true, NextDueAt: testNow.Add(time.Minute)}, want: pm.Critical, notifications: 1},
		{name: "first-start-overdue", status: decisionrunner.Status{LoopStarted: true, LoopRunning: true, NextDueAt: testNow.Add(-time.Minute)}, want: pm.Critical, notifications: 1},
		{name: "first-inflight-over-budget", status: decisionrunner.Status{LoopStarted: true, LoopRunning: true, InFlight: true, LastStartedAt: testNow.Add(-9 * time.Minute)}, want: pm.Critical, notifications: 1},
		{name: "first-cycle-error", status: decisionrunner.Status{LoopStarted: true, LoopRunning: true, NextDueAt: testNow.Add(time.Minute), LastError: "cycle failed"}, want: pm.Warning, notifications: 1},
		{name: "no-first-schedule-evidence", status: decisionrunner.Status{LoopStarted: true, LoopRunning: true}, want: pm.Unknown, notifications: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := fixtureParams()
			p.RunnerSnapshot = func() decisionrunner.Status { return tc.status }
			c, err := New(p)
			if err != nil {
				t.Fatal(err)
			}
			var calls atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); io.WriteString(w, `{"code":0}`) }))
			defer server.Close()
			cfg, err := pm.LoadConfig(func(string) string { return "" })
			if err != nil {
				t.Fatal(err)
			}
			cfg.Enabled = true
			cfg.WebhookURL = server.URL
			cfg.StatePath = filepath.Join(t.TempDir(), "alerts.json")
			monitor, err := pm.Build(pm.BuildParams{Config: cfg, Component: "trading-execution", Now: func() time.Time { return testNow }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Collector: pm.CollectFunc(func(_ context.Context, now time.Time) ([]pm.Check, error) { return c.schedule(now), nil })})
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := monitor.Refresh(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if check := find(t, snapshot.Checks, "decision.schedule", "engine"); check.Status != tc.want {
				t.Fatalf("check=%+v want=%s", check, tc.want)
			}
			if calls.Load() != tc.notifications {
				t.Fatalf("notifications=%d want=%d", calls.Load(), tc.notifications)
			}
		})
	}
}

// TestPredictionCoverageCountsOnlyTheAccountsRun: an account on run 2 counts
// only run-2 predictions; run 1 of the same model never covers it.
func TestPredictionCoverageCountsOnlyTheAccountsRun(t *testing.T) {
	p := fixtureParams()
	p.Bindings[0].PredictionRun = 2
	first := validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-time.Hour))
	second := validPrediction("market-b", domain.MarketSourcePolymarket, testNow.Add(-time.Hour))
	second.PredictionRun = 2
	p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: []domain.Prediction{first, second}}}
	check := find(t, collect(t, p), "prediction.coverage", p.Bindings[0].Scope())
	if check.Evidence["effective_markets"] != "1" {
		t.Fatal(check)
	}
	p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: []domain.Prediction{first}}}
	check = find(t, collect(t, p), "prediction.coverage", p.Bindings[0].Scope())
	if check.Evidence["effective_markets"] != "0" {
		t.Fatal(check)
	}
}

func TestMixedSourceCoverageDoesNotBorrowResultsAcrossAccounts(t *testing.T) {
	p := fixtureParams()
	const model = "Astra 6.3 Persistent"
	p.SourceModes[model] = domain.PredictionSourceModeDirect
	follower := Binding{StrategyExecutionBinding: domain.StrategyExecutionBinding{
		PredictionModelID: model, ModelID: model, PredictionRun: 1,
		StrategyID: "strategy-a", ExecutionAccountID: "wallet-2", MarketSource: domain.MarketSourcePolymarket,
	}}
	p.Bindings = append(p.Bindings, follower)
	leader := validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-time.Hour))
	wrongChannel := leader
	wrongChannel.PredictionID, wrongChannel.Model.Name = "sandbox-astra", model
	wrongRun := wrongChannel
	wrongRun.PredictionID, wrongRun.SandboxID, wrongRun.PredictionRun = "direct-astra-2", "", 2
	snapshot := domain.PredictionSnapshot{SnapshotID: "snapshot-mixed", Predictions: []domain.Prediction{leader, wrongChannel, wrongRun}}
	p.Predictions = predictionFixture{snapshot: snapshot}
	checks := collect(t, p)
	if c := find(t, checks, "prediction.coverage", p.Bindings[0].Scope()); c.Status != pm.Healthy || c.Evidence["source_mode"] != "SANDBOX" {
		t.Fatal(c)
	}
	if c := find(t, checks, "prediction.coverage", follower.Scope()); c.Status != pm.Suppressed || c.Evidence["effective_markets"] != "0" || c.Evidence["wrong_source_rows"] != "1" {
		t.Fatal(c)
	}
	direct := wrongRun
	direct.PredictionID, direct.PredictionRun = "direct-astra-1", 1
	snapshot.Predictions = append(snapshot.Predictions, direct)
	p.Predictions = predictionFixture{snapshot: snapshot}
	if c := find(t, collect(t, p), "prediction.coverage", follower.Scope()); c.Status != pm.Healthy || c.Evidence["source_mode"] != "DIRECT" || c.Evidence["effective_markets"] != "1" ||
		c.Evidence["leader_gated"] != "1" || c.Evidence["leader_ready"] != "0" {
		t.Fatal(c)
	}

	// Even when the leader is paused, only its matching round can release
	// the Direct follower. A task is distinct from an available result.
	p.Bindings[0].StrategyDisabled = true
	leader.GenerationID, direct.GenerationID = 42, 42
	snapshot.Predictions = []domain.Prediction{leader, direct}
	snapshot.ExpectedPredictions = []domain.PredictionExpectation{
		{MarketID: "market-a", PredictionModelID: model, Status: domain.PredictionExpectationCompleted},
		{MarketID: "market-b", PredictionModelID: model, Status: domain.PredictionExpectationPending, TaskAvailableAt: testNow.Add(-time.Minute)},
	}
	p.Predictions = predictionFixture{snapshot: snapshot}
	checks = collect(t, p)
	if c := find(t, checks, "prediction.coverage", follower.Scope()); c.Evidence["leader_account"] != "account-a" || c.Evidence["leader_ready"] != "1" || c.Evidence["leader_gated"] != "0" {
		t.Fatal(c)
	}
	if c := find(t, checks, "prediction.venue", "POLYMARKET/"+follower.Scope()); c.Evidence["expected_direct_tasks"] != "2" || c.Evidence["pending_direct_tasks"] != "1" {
		t.Fatal(c)
	}
}

func TestSameNameChannelsHaveIndependentCoverageAndTasks(t *testing.T) {
	p := fixtureParams()
	p.SourceModes = nil
	p.Bindings[0].PredictionSourceMode = domain.PredictionSourceModeSandbox
	follower := p.Bindings[0]
	follower.ExecutionAccountID = "wallet-3"
	follower.PredictionSourceMode = domain.PredictionSourceModeDirect
	p.Bindings = append(p.Bindings, follower)
	leader := validPrediction("market-a", domain.MarketSourcePolymarket, testNow.Add(-time.Hour))
	leader.GenerationID = 42
	direct := leader
	direct.PredictionID, direct.SandboxID = "pred-direct", ""
	snapshot := domain.PredictionSnapshot{
		Predictions:         []domain.Prediction{direct},
		ExpectedPredictions: []domain.PredictionExpectation{{MarketID: "market-a", PredictionModelID: direct.Model.Name, Status: domain.PredictionExpectationCompleted}},
	}
	p.Predictions = predictionFixture{snapshot: snapshot}
	checks := collect(t, p)
	if c := find(t, checks, "prediction.coverage", p.Bindings[0].Scope()); c.Evidence["effective_markets"] != "0" || c.Evidence["wrong_source_rows"] != "0" {
		t.Fatal(c)
	}
	if c := find(t, checks, "prediction.coverage", follower.Scope()); c.Evidence["leader_gated"] != "1" || c.Evidence["effective_markets"] != "1" {
		t.Fatal(c)
	}
	for i, want := range []string{"0", "1"} {
		if c := find(t, checks, "prediction.venue", "POLYMARKET/"+p.Bindings[i].Scope()); c.Evidence["expected_direct_tasks"] != want {
			t.Fatal(c)
		}
	}
	snapshot.Predictions = append(snapshot.Predictions, leader)
	p.Predictions = predictionFixture{snapshot: snapshot}
	if c := find(t, collect(t, p), "prediction.coverage", follower.Scope()); c.Evidence["leader_ready"] != "1" || c.Evidence["wrong_source_rows"] != "0" || c.Evidence["effective_markets"] != "1" {
		t.Fatal(c)
	}
}

func TestRoundDirectQuietWindowRequiresNoMatchingTask(t *testing.T) {
	p := fixtureParams()
	b := p.Bindings[0]
	b.ExecutionAccountID = "wallet-3"
	b.PredictionSourceMode = domain.PredictionSourceModeDirect
	p.Bindings = append(p.Bindings, b)
	manifest := domain.PredictionExpectation{MarketID: "market-a", PredictionModelID: b.PredictionModelID, Status: domain.PredictionExpectationPending, TaskAvailableAt: testNow.Add(-time.Hour), MarketSource: domain.MarketSourceKalshi}
	for _, tc := range []struct {
		venue domain.MarketSource
		want  string
	}{{domain.MarketSourceKalshi, pm.Suppressed}, {domain.MarketSourcePolymarket, pm.Critical}} {
		manifest.MarketSource = tc.venue
		p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{ExpectedPredictions: []domain.PredictionExpectation{manifest}}}
		if c := find(t, collect(t, p), "prediction.coverage", b.Scope()); c.Status != tc.want {
			t.Fatalf("venue=%s check=%+v", tc.venue, c)
		}
	}
}

func TestRoundDirectLateCompletionDoesNotExtendCoverageWindow(t *testing.T) {
	p := fixtureParams()
	follower := p.Bindings[0]
	follower.ExecutionAccountID = "wallet-3"
	follower.PredictionSourceMode = domain.PredictionSourceModeDirect
	p.Bindings = append(p.Bindings, follower)
	at := testNow.Add(-p.PredictionLookback - 10*time.Minute)
	row := validPrediction("expired", domain.MarketSourcePolymarket, at)
	row.SandboxID = ""
	row.CompletedAt = at.Add(14 * time.Minute)
	row.AvailableAt = row.CompletedAt
	manifest := domain.PredictionExpectation{MarketID: row.MarketID, PredictionModelID: row.Model.Name, MarketSource: row.MarketSource, PredictionAsOf: at, TaskAvailableAt: at, Status: domain.PredictionExpectationCompleted, ResultAvailableAt: &row.AvailableAt}
	check := func(want string) {
		t.Helper()
		p.Predictions = predictionFixture{snapshot: domain.PredictionSnapshot{Predictions: []domain.Prediction{row}, ExpectedPredictions: []domain.PredictionExpectation{manifest}}}
		if c := find(t, collect(t, p), "prediction.coverage", follower.Scope()); c.Status != want {
			t.Fatal(c)
		}
	}
	check(pm.Suppressed)
	manifest.PredictionAsOf = testNow.Add(-p.PredictionLookback)
	check(pm.Critical)
	manifest.Status = domain.PredictionExpectationPending
	manifest.ResultAvailableAt = nil
	manifest.TaskAvailableAt = testNow.Add(-time.Minute)
	check(pm.Suppressed)
	manifest.TaskAvailableAt = testNow.Add(-31 * time.Minute)
	check(pm.Critical)
}
