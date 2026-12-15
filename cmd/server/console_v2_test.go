package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/config"
	"github.com/UniPat-AI/trading_execution/internal/domain"
	"github.com/UniPat-AI/trading_execution/internal/service/accountmaintenance"
	"github.com/UniPat-AI/trading_execution/internal/service/consolev2"
	"github.com/UniPat-AI/trading_execution/internal/service/decisioncycle"
	"github.com/UniPat-AI/trading_execution/internal/service/decisionrunner"
)

type consoleV2TestCycle struct{}

func (consoleV2TestCycle) Run(_ context.Context, boundary time.Time) (decisioncycle.RunResult, error) {
	return decisioncycle.RunResult{DecisionAt: boundary}, nil
}

func TestConsoleV2RuntimeConfigProjectsBindingsAndRunnerSnapshot(t *testing.T) {
	runner, err := decisionrunner.New(decisionrunner.Params{
		Cycle: consoleV2TestCycle{}, Interval: decisionrunner.RequiredInterval,
		StartupDelay: time.Second, MaxStartLateness: time.Second,
		Timeout: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 10, 16, 8, 0, 0, 0, time.UTC)
	cfg := config.Config{DecisionCycle: config.DecisionCycle{
		Enabled: true, Interval: decisionrunner.RequiredInterval,
		OrderSubmissionEnabled: true,
		PredictionModelID:      "source-model", PredictionSourceMode: domain.PredictionSourceModeSandbox,
		Accounts: []config.DecisionAccount{
			{ExecutionAccountID: "wallet-1", MarketSource: domain.MarketSourcePolymarket, PredictionRun: 2,
				StrategyID: domain.StrategyIDMultfactorV2, Mode: config.DecisionAccountPaused},
			{ExecutionAccountID: "kalshi:main", MarketSource: domain.MarketSourceKalshi,
				StrategyID: "brier_mid_edge_once", Mode: config.DecisionAccountActive},
		},
	}}
	live := &liveRuntime{decisionRunner: runner}
	reader := consolev2.New(nil, consoleV2RuntimeConfig(cfg, live, now))
	value, err := reader.Runtime(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !value.Runner.Enabled || value.Runner.State != "not_started" || value.Runner.IntervalSeconds != 600 ||
		len(value.Bindings) != 2 || value.Bindings[0].PredictionModelID != "source-model" ||
		value.Bindings[0].ModelID != "source-model" || value.Bindings[0].SourceMode != "SANDBOX" ||
		value.Bindings[0].MarketSource != "POLYMARKET" || value.Bindings[0].Mode != "PAUSED" ||
		value.Bindings[1].ExecutionAccountID != "kalshi:main" || value.Bindings[1].MarketSource != "KALSHI" ||
		value.Bindings[1].Mode != "ACTIVE" || !value.Submission.OrderSubmissionEnabled ||
		// An account without an explicit run consumes the first run.
		value.Bindings[0].PredictionRun != 2 || value.Bindings[1].PredictionRun != 1 {
		t.Fatalf("runtime projection = %#v", value)
	}
	// The retired switches keep their neutral values in the console contract.
	submission := value.Submission
	if len(submission.SubmissionDisabledAccounts) != 0 || !submission.KalshiStrategyInputEnabled ||
		strings.Join(submission.EntryDisabledAccounts, ",") != "wallet-1" ||
		strings.Join(submission.StrategyDisabledAccounts, ",") != "wallet-1" {
		t.Fatalf("submission projection = %#v", submission)
	}
}

func TestConsoleV2AccountsUseValidatedVenueMembership(t *testing.T) {
	cfg := config.Config{Kalshi: config.Kalshi{LiveAccounts: []config.KalshiLiveAccount{{ExecutionAccountID: "kalshi:main", APIKeyID: "never-export-key"}, {ExecutionAccountID: "kalshi:unregistered-route"}}}}
	live := &liveRuntime{polymarketAccounts: []string{"main"}, kalshiAccounts: []string{"kalshi:main"}, activeAccounts: []string{"main", "kalshi:main"}}
	projected := consoleV2RuntimeConfig(cfg, live, time.Now())
	if len(projected.ManagedAccounts) != 2 || projected.ManagedAccounts[0].MarketSource != "POLYMARKET" || projected.ManagedAccounts[1].MarketSource != "KALSHI" || projected.ManagedAccounts[1].ExecutionAccountID != "kalshi:main" {
		t.Fatalf("venue membership %#v", projected.ManagedAccounts)
	}
	if empty := consoleV2RuntimeConfig(cfg, nil, time.Now()); len(empty.ManagedAccounts) != 0 {
		t.Fatal("unvalidated config exposed as account directory")
	}
}

func TestConsoleV2RuntimeReportsMaintenanceAccountsAsSubmissionDisabled(t *testing.T) {
	registry := accountmaintenance.New()
	live := &liveRuntime{maintenance: registry, polymarketAccounts: []string{"main", "wallet-7"}}
	reader := consolev2.New(nil, consoleV2RuntimeConfig(config.Config{}, live, time.Now()))
	value, err := reader.Runtime(context.Background())
	if err != nil || len(value.Submission.SubmissionDisabledAccounts) != 0 {
		t.Fatalf("runtime without maintenance = %#v, %v", value.Submission, err)
	}
	registry.Enter("wallet-7", accountmaintenance.ReasonPreflightCLOBAuth, "401")
	registry.Enter("kalshi:main", accountmaintenance.ReasonKalshiRouteUnavailable, "bad key")
	value, err = reader.Runtime(context.Background())
	if err != nil || strings.Join(value.Submission.SubmissionDisabledAccounts, ",") != "kalshi:main,wallet-7" {
		t.Fatalf("runtime with maintenance = %#v, %v", value.Submission, err)
	}
	registry.Exit("wallet-7", accountmaintenance.ReasonPreflightCLOBAuth)
	value, _ = reader.Runtime(context.Background())
	if strings.Join(value.Submission.SubmissionDisabledAccounts, ",") != "kalshi:main" {
		t.Fatalf("runtime after leaving maintenance = %#v", value.Submission)
	}
}

func TestConsoleV2ProjectsPerAccountSourceModes(t *testing.T) {
	cfg := config.Config{DecisionCycle: config.DecisionCycle{
		PredictionModelID: "v4.1 flash", PredictionSourceMode: domain.PredictionSourceModeSandbox,
		Accounts: []config.DecisionAccount{
			{ExecutionAccountID: "wallet-8", StrategyID: "brier_mid_edge_once", Mode: config.DecisionAccountActive},
			{ExecutionAccountID: "wallet-2", StrategyID: "brier_mid_edge_once", Mode: config.DecisionAccountPaused,
				PredictionModelID: "Astra 6.3 Persistent", PredictionSourceMode: domain.PredictionSourceModeDirect},
			{ExecutionAccountID: "wallet-3", StrategyID: "brier_mid_edge_once", Mode: config.DecisionAccountPaused,
				PredictionModelID: "v4.1 flash", PredictionSourceMode: domain.PredictionSourceModeDirect},
		},
	}}
	bindings := consoleV2RuntimeConfig(cfg, nil, time.Now()).Bindings
	if len(bindings) != 3 || bindings[2].PredictionModelID != bindings[0].PredictionModelID || bindings[2].SourceMode != "DIRECT" || bindings[0].SourceMode != "SANDBOX" || bindings[1].SourceMode != "DIRECT" ||
		bindings[1].PredictionModelID != "Astra 6.3 Persistent" || bindings[1].PredictionRun != 1 || bindings[1].Mode != "PAUSED" {
		t.Fatalf("bindings = %#v", bindings)
	}
}
