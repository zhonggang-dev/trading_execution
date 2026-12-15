// Package tradingmonitor describes trading readiness without executing work.
package tradingmonitor

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/domain"
	"github.com/UniPat-AI/trading_execution/internal/port"
	"github.com/UniPat-AI/trading_execution/internal/service/decisioncycle"
	"github.com/UniPat-AI/trading_execution/internal/service/decisionrunner"
	pm "github.com/UniPat-AI/trading_execution/internal/service/pipelinemonitor"
)

// Binding is one execution account. It trades exactly one venue, its
// MarketSource (empty means Polymarket).
type Binding struct {
	domain.StrategyExecutionBinding
	EntryDisabled    bool
	StrategyDisabled bool
}

func (b Binding) Venue() domain.MarketSource {
	return normalizedVenue(b.MarketSource)
}

func (b Binding) Scope() string {
	return b.ExecutionAccountID + "/" + b.PredictionModelID + "/" + b.StrategyID
}

// EvidenceSource uses bounded read-only queries. It must never call a venue or
// mutate an intent, reservation, ledger, risk policy or reconciliation run.
type EvidenceSource interface {
	Observe(context.Context, time.Time, []Binding) ([]pm.Check, error)
}

type Params struct {
	Enabled             bool
	SubmissionEnabled   bool
	StartedAt           time.Time
	Interval            time.Duration
	MaxStartLateness    time.Duration
	CycleTimeout        time.Duration
	PredictionLookback  time.Duration
	Bindings            []Binding
	SourceModes         map[string]domain.PredictionSourceMode
	Predictions         port.PredictionSource
	RunnerSnapshot      func() decisionrunner.Status
	HeartbeatCheck      func(context.Context, string) error
	ReconciliationCheck func(context.Context, string) error
	Evidence            EvidenceSource
}

type Collector struct{ params Params }

func New(params Params) (*Collector, error) {
	if params.Interval <= 0 || params.MaxStartLateness <= 0 || params.CycleTimeout <= 0 || params.PredictionLookback <= 0 {
		return nil, fmt.Errorf("trading monitoring requires positive business timing limits")
	}
	params.Bindings = append([]Binding(nil), params.Bindings...)
	for i, b := range params.Bindings {
		params.Bindings[i].StrategyExecutionBinding = b.StrategyExecutionBinding.Normalize()
		if b.PredictionSourceMode == "" {
			params.Bindings[i].PredictionSourceMode = params.SourceModes[b.PredictionModelID]
		}
	}
	return &Collector{params: params}, nil
}

func (c *Collector) Collect(ctx context.Context, now time.Time) ([]pm.Check, error) {
	p := c.params
	if !p.Enabled {
		return []pm.Check{{ID: "decision.schedule", Scope: "engine", Status: pm.Suppressed, Summary: "决策周期按配置关闭"}}, nil
	}
	checks := c.schedule(now)
	active := make([]Binding, 0, len(p.Bindings))
	for _, b := range p.Bindings {
		if b.StrategyDisabled {
			checks = append(checks, pm.Check{ID: "binding.processing", Scope: b.Scope(), Status: pm.Suppressed, Summary: "路由按配置停用", Details: "不将主动停用的钱包解释为预测或策略故障"})
			continue
		}
		active = append(active, b)
		checks = append(checks, c.accountChecks(ctx, b)...)
	}
	if len(active) == 0 {
		return append(checks, pm.Check{ID: "prediction.coverage", Scope: "engine", Status: pm.Suppressed, Summary: "没有启用的策略路由"}), nil
	}
	needsPredictions := false
	for _, b := range active {
		if !b.EntryDisabled && p.SubmissionEnabled {
			needsPredictions = true
		}
	}
	if !needsPredictions {
		for _, b := range active {
			checks = append(checks, pm.Check{ID: "prediction.coverage", Scope: b.Scope(), Status: pm.Suppressed, Summary: "路由按配置不要求新开仓概率"})
		}
	} else if p.Predictions == nil {
		checks = append(checks, pm.Check{ID: "prediction.observation", Scope: "engine", Status: pm.Unknown, Summary: "概率快照读取器未配置"})
	} else if snapshot, err := p.Predictions.Snapshot(ctx, now, p.PredictionLookback); err != nil {
		checks = append(checks, pm.Check{ID: "prediction.observation", Scope: "engine", Status: pm.Unknown, Summary: "无法读取可交易概率", Details: "读取失败不是零预测；原始错误不进入通知以避免泄露凭证或上游响应"})
	} else {
		checks = append(checks, c.predictionChecks(snapshot, active, now)...)
	}
	if p.Evidence == nil {
		checks = append(checks, pm.Check{ID: "trading.database", Scope: "engine", Status: pm.Unknown, Summary: "交易业务观测未配置"})
	} else {
		observed, err := p.Evidence.Observe(ctx, now, active)
		checks = append(checks, observed...)
		if err != nil {
			checks = append(checks, pm.Check{ID: "trading.database", Scope: "engine", Status: pm.Unknown, Summary: "交易业务记录读取不完整", Details: "未完成部分不能视作健康或无任务"})
		}
	}
	return checks, nil
}

func (c *Collector) schedule(now time.Time) []pm.Check {
	p := c.params
	check := pm.Check{ID: "decision.schedule", Scope: "engine", Status: pm.Healthy, Summary: "决策调度循环正常"}
	if p.RunnerSnapshot == nil {
		check.Status = pm.Unknown
		check.Summary = "决策 Runner 状态不可读"
		return []pm.Check{check}
	}
	s := p.RunnerSnapshot()
	check.Evidence = map[string]string{"last_started_at": stamp(s.LastStartedAt), "last_completed_at": stamp(s.LastCompletedAt), "last_succeeded_at": stamp(s.LastSucceededAt), "next_due_at": stamp(s.NextDueAt), "skipped_boundaries": strconv.FormatUint(s.SkippedBoundaries, 10)}
	switch {
	case !s.LoopStarted || !s.LoopRunning:
		check.Status = pm.Critical
		check.Summary = "决策调度循环未运行"
	case s.InFlight && now.After(s.LastStartedAt.Add(p.CycleTimeout)):
		check.Status = pm.Critical
		check.Summary = "决策周期超过运行预算"
	case !s.InFlight && !s.NextDueAt.IsZero() && now.After(s.NextDueAt.Add(p.MaxStartLateness)):
		check.Status = pm.Critical
		check.Summary = "决策周期错过启动窗口"
	case s.LastError != "":
		check.Status = pm.Warning
		check.Summary = "最近决策周期存在错误"
		check.Details = "查看该轮策略、行情、覆盖门禁和投递的具体观测；不将所有账户一概判为不可交易"
	case s.LastCompletedAt.IsZero() && (s.InFlight || !s.NextDueAt.IsZero()):
		check.Status = pm.Suppressed
		check.Summary = "等待当前进程首次计划周期完成"
		check.Details = "调度循环正常，正在等待允许的首轮启动窗口或处理首轮任务；停止、迟到和超时条件仍优先告警"
	case s.LastCompletedAt.IsZero():
		check.Status = pm.Unknown
		check.Summary = "等待当前进程首次决策周期完成"
	}
	return []pm.Check{check}
}

func (c *Collector) accountChecks(ctx context.Context, b Binding) []pm.Check {
	checks := []pm.Check{}
	for _, p := range []struct {
		id, summary string
		check       func(context.Context, string) error
	}{
		{"account.reconciliation", "账户对账就绪", c.params.ReconciliationCheck},
		{"account.heartbeat", "交易所心跳就绪", c.params.HeartbeatCheck},
	} {
		check := pm.Check{ID: p.id, Scope: "POLYMARKET/" + b.Scope(), Status: pm.Healthy, Summary: p.summary}
		if b.Venue() == domain.MarketSourceKalshi {
			check.Scope = "KALSHI/" + b.Scope()
			check.Status = pm.Suppressed
			check.Summary = "Kalshi 不适用 Polymarket 对账与心跳门禁"
		} else if p.check == nil {
			check.Status = pm.Unknown
			check.Summary = "账户运行时观测不可读"
		} else if err := p.check(ctx, b.ExecutionAccountID); err != nil {
			check.Status = pm.Critical
			check.Summary = p.summary + "检查未通过"
			check.Details = "仅表示本账户对应的 placement 就绪门禁；不限制 Cancel/Get，也不宣称其他钱包受到影响"
		}
		checks = append(checks, check)
	}
	if b.EntryDisabled || !c.params.SubmissionEnabled {
		checks = append(checks, pm.Check{ID: "binding.entry", Scope: b.Scope(), Status: pm.Suppressed, Summary: "新开仓按配置关闭", Details: "不据此认定合法 SELL 或持仓管理已停止"})
	}
	return checks
}

func (c *Collector) predictionChecks(snapshot domain.PredictionSnapshot, bindings []Binding, now time.Time) []pm.Check {
	models := []string{}
	var routes []domain.StrategyExecutionBinding
	seen := map[string]bool{}
	for _, b := range bindings {
		if b.EntryDisabled || !c.params.SubmissionEnabled {
			continue
		}
		routes = append(routes, b.StrategyExecutionBinding)
		if b.PredictionSourceMode == domain.PredictionSourceModeDirect && !seen[b.PredictionModelID] {
			models = append(models, b.PredictionModelID)
			seen[b.PredictionModelID] = true
		}
	}
	expectations, expectationErr := domain.SelectEffectivePredictionExpectations(snapshot.ExpectedPredictions, models)
	if expectationErr != nil {
		return []pm.Check{{ID: "prediction.observation", Scope: "engine", Status: pm.Unknown, Summary: "任务期望身份无法确定"}}
	}
	effective, err := decisioncycle.EffectivePredictionsForMonitoring(snapshot.Predictions, routes, now.Add(-c.params.PredictionLookback))
	if err != nil {
		return []pm.Check{{ID: "prediction.observation", Scope: "engine", Status: pm.Unknown, Summary: "概率来源或版本身份无法确定", Details: "复用生产实际筛选规则，歧义结果不作为有效概率"}}
	}
	configured := make([]domain.StrategyExecutionBinding, 0, len(c.params.Bindings))
	for _, b := range c.params.Bindings {
		configured = append(configured, b.StrategyExecutionBinding.Normalize())
	}
	coverage, err := decisioncycle.CrossSourceCoverageForMonitoring(snapshot.Predictions, effective, configured, now, c.params.PredictionLookback)
	if err != nil {
		return []pm.Check{{ID: "prediction.observation", Scope: "engine", Status: pm.Unknown, Summary: "跨来源先手预测配置无法确定"}}
	}
	checks := []pm.Check{}
	for _, b := range bindings {
		count := 0
		wrongSource := 0
		expiresAt := time.Time{}
		byVenue := map[domain.MarketSource]int{}
		for _, raw := range snapshot.Predictions {
			// A sibling account may deliberately use the same model and
			// run over the other channel. Its row is not a misdelivery.
			if b.SelectsModelRun(raw) && raw.SourceMode() != b.PredictionSourceMode &&
				!slices.ContainsFunc(configured, func(other domain.StrategyExecutionBinding) bool { return other.SelectsPrediction(raw) }) {
				wrongSource++
			}
		}
		for _, p := range effective {
			if !b.SelectsPrediction(p) {
				continue
			}
			source := p.MarketSource.Normalize()
			if source == "" {
				source = domain.MarketSourcePolymarket
			}
			if source != b.Venue() {
				continue
			}
			if p.EndAt != nil && !p.EndAt.After(now) {
				continue
			}
			count++
			byVenue[source]++
			expires := p.PredictionAsOf.Add(c.params.PredictionLookback)
			if t := p.CompletedAt.Add(c.params.PredictionLookback); t.Before(expires) {
				expires = t
			}
			if p.EndAt != nil && p.EndAt.Before(expires) {
				expires = *p.EndAt
			}
			if expires.After(expiresAt) {
				expiresAt = expires
			}
		}
		check := pm.Check{ID: "prediction.coverage", Scope: b.Scope(), Status: pm.Healthy, Summary: "路由具有有效开仓概率", Evidence: map[string]string{"source_model": b.PredictionModelID, "source_mode": string(b.PredictionSourceMode), "effective_markets": strconv.Itoa(count), "polymarket_markets": strconv.Itoa(byVenue[domain.MarketSourcePolymarket]), "kalshi_markets": strconv.Itoa(byVenue[domain.MarketSourceKalshi]), "wrong_source_rows": strconv.Itoa(wrongSource), "last_input_expires_at": stamp(expiresAt), "snapshot_id": snapshot.SnapshotID}}
		gate, crossSource := coverage[b.ExecutionAccountID]
		batchDirect := crossSource && b.PredictionSourceMode == domain.PredictionSourceModeDirect
		// Direct tasks can be retained by completed_at after their earlier
		// prediction_as_of has expired. Keep them in venue diagnostics, but
		// do not require entry coverage from a naturally expired batch.
		needsCoverage := slices.ContainsFunc(expectations, func(e domain.PredictionExpectation) bool {
			if e.PredictionModelID != b.PredictionModelID || normalizedVenue(e.MarketSource) != b.Venue() {
				return false
			}
			if e.Status == domain.PredictionExpectationPending {
				return now.Sub(e.TaskAvailableAt) > min(30*time.Minute, c.params.PredictionLookback/4)
			}
			return !e.PredictionAsOf.Before(now.Add(-c.params.PredictionLookback))
		})
		switch {
		case b.EntryDisabled || !c.params.SubmissionEnabled:
			check.Status = pm.Suppressed
			check.Summary = "路由按配置不要求新开仓概率"
		case b.PredictionSourceMode == domain.PredictionSourceModeSandbox && count == 0:
			check.Status = pm.Suppressed
			check.Summary = "Sandbox 批次当前没有有效开仓概率"
			check.Details = "Sandbox 按预测计划批次供给，不要求全天连续有概率；零覆盖仅作诊断，具体任务失败与超预算由上游和 Worker 检查"
		case batchDirect && count == 0 && !needsCoverage:
			check.Status = pm.Suppressed
			check.Summary = "轮次 Direct 路由暂无到期应交付的有效预测"
			check.Details = "已过期的结果和预算内等待任务保留在分来源统计。未派发时由中台按发布成员核对"
		case count == 0:
			check.Status = pm.Critical
			check.Summary = "活动路由缺少可交易概率"
			check.Details = "按精确源模型、DIRECT/SANDBOX、PIT 和有效期过滤后为空；只说明开仓输入不足，不说明 SELL/撤单失效"
		case expiresAt.Sub(now) <= min(30*time.Minute, c.params.PredictionLookback/4):
			if b.PredictionSourceMode == domain.PredictionSourceModeSandbox || batchDirect {
				check.Status = pm.Suppressed
				check.Summary = "批次概率即将自然到期"
				check.Details = "保留生产有效期和真实覆盖数量；不将批次之间的正常空窗解释为预测故障"
			} else {
				check.Status = pm.Warning
				check.Summary = "当前有效概率即将全部过期"
				check.Details = "若下一批没有及时回传，该路由将缺少开仓输入"
			}
		}
		if crossSource && !b.EntryDisabled && c.params.SubmissionEnabled {
			check.Evidence["leader_account"] = gate.LeaderAccount
			check.Evidence["leader_gated"] = strconv.Itoa(gate.Held)
			check.Evidence["leader_ready"] = strconv.Itoa(gate.Ready)
			check.Evidence["held_expiring_within_interval"] = strconv.Itoa(gate.Expiring)
			if gate.Held > 0 && check.Status == pm.Healthy {
				check.Summary = "已收到预测，部分或全部市场等待同轮先手"
				check.Details = "有效概率按先手过滤前统计，只有同轮同市场且条件一致的结果会进入买入策略"
			}
		}
		checks = append(checks, check)
		for _, venue := range []domain.MarketSource{domain.MarketSourcePolymarket, domain.MarketSourceKalshi} {
			expected, pending := 0, 0
			oldestPending := time.Time{}
			for _, e := range expectations {
				if b.PredictionSourceMode != domain.PredictionSourceModeDirect || e.PredictionModelID != b.PredictionModelID || normalizedVenue(e.MarketSource) != venue {
					continue
				}
				expected++
				if e.Status == domain.PredictionExpectationPending {
					pending++
					if oldestPending.IsZero() || e.TaskAvailableAt.Before(oldestPending) {
						oldestPending = e.TaskAvailableAt
					}
				}
			}
			status := pm.Healthy
			summary := "分来源概率观测"
			if b.EntryDisabled || !c.params.SubmissionEnabled {
				status = pm.Suppressed
				summary = "该路由按配置不要求新开仓输入"
			} else if venue != b.Venue() {
				status = pm.Suppressed
				summary = "该路由不交易此来源"
			} else if pending > 0 {
				budget := min(30*time.Minute, c.params.PredictionLookback/4)
				status = pm.Suppressed
				summary = "已发布的 Direct 任务仍在处理中"
				if oldestPending.IsZero() || oldestPending.After(now) {
					status = pm.Unknown
					summary = "Direct 等待任务缺少可信发布时间"
				} else if now.Sub(oldestPending) > budget {
					status = pm.Warning
					summary = "Direct 预测任务等待超过观测预算"
					if byVenue[venue] == 0 {
						status = pm.Critical
						summary = "该来源有超时预测任务且没有有效结果"
					}
				}
			} else if byVenue[venue] == 0 && expected > 0 {
				status = pm.Suppressed
				summary = "已回传 Direct 任务，当前无有效开仓概率"
			} else if byVenue[venue] == 0 {
				status = pm.Suppressed
				summary = "缺少该来源的应预测集合，不单独判定缺盘"
			}
			checks = append(checks, pm.Check{ID: "prediction.venue", Scope: string(venue) + "/" + b.Scope(), Status: status, Summary: summary, Details: "Sandbox 的应预测集合由中台 dispatch 观测，不能从已有结果并集反推；Direct 等待预算仅用于提醒，不改变业务资格", Evidence: map[string]string{"effective_markets": strconv.Itoa(byVenue[venue]), "expected_direct_tasks": strconv.Itoa(expected), "pending_direct_tasks": strconv.Itoa(pending), "oldest_pending_at": stamp(oldestPending)}})
		}
	}
	return checks
}

func normalizedVenue(v domain.MarketSource) domain.MarketSource {
	if n := v.Normalize(); n != "" {
		return n
	}
	return domain.MarketSourcePolymarket
}
func stamp(t time.Time) string {
	if t.IsZero() {
		return "unknown"
	}
	return t.UTC().Format(time.RFC3339)
}
