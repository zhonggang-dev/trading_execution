package decisioncycle

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/adapter/predictioninfra"
	"github.com/UniPat-AI/trading_execution/internal/domain"
)

// DIRECT_ROUND_SNAPSHOT_FILE may point at an isolated producer's full JSON
// response. Only a loopback HTTP server, in-memory recorder, synthetic books
// and a SKIP strategy are used. There is no execution or persistence adapter.
func TestDirectRoundReplay(t *testing.T) {
	body := directReplayBody(t)
	var envelope struct {
		Data struct {
			DecisionAt time.Time `json:"decision_at"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatal(err)
	}
	at := envelope.Data.DecisionAt
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/live-predictions/snapshot" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	defer server.Close()
	client, err := predictioninfra.New(predictioninfra.Params{BaseURL: server.URL, BearerToken: "local-only", HTTPClient: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := client.Snapshot(t.Context(), at, 3*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	type route struct {
		model string
		mode  domain.PredictionSourceMode
	}
	leaderRoute, astraRoute, liangRoute := route{flashModel, domain.PredictionSourceModeSandbox}, route{astraModel, domain.PredictionSourceModeDirect}, route{flashModel, domain.PredictionSourceModeDirect}
	type roundInputs map[route]domain.Prediction
	rounds := make(map[roundMarket]roundInputs)
	for _, p := range snapshot.Predictions {
		if p.GenerationID <= 0 || p.MarketSource.Normalize() != domain.MarketSourcePolymarket || p.EffectiveRun() != 1 {
			continue
		}
		r := route{p.Model.Name, p.SourceMode()}
		switch r {
		case leaderRoute, astraRoute, liangRoute:
		default:
			continue
		}
		k := roundMarketOf(p)
		if rounds[k] == nil {
			rounds[k] = make(roundInputs)
		}
		if _, duplicate := rounds[k][r]; duplicate {
			t.Fatalf("duplicate %q for %+v", p.Model.Name, k)
		}
		rounds[k][r] = p
	}
	complete := 0
	for k, group := range rounds {
		if len(group) != 3 {
			continue
		}
		complete++
		leader, astra, online := group[leaderRoute], group[astraRoute], group[liangRoute]
		for _, arrived := range []bool{false, true} {
			input := snapshot
			input.Predictions = []domain.Prediction{astra, online}
			if arrived {
				input.Predictions = append(input.Predictions, leader)
			}
			fixture := onlineQueue(nil)
			fixture.params.PredictionSource = fakePredictionSource{snapshot: input}
			fixture.params.Now = func() time.Time { return at.Add(5 * time.Second) }
			fixture.books.books = polymarketBooks(at, leader)
			service, err := New(fixture.params)
			if err != nil {
				t.Fatal(err)
			}
			result, err := service.Run(t.Context(), at)
			if err != nil {
				t.Fatal(err)
			}
			for account, p := range map[string]domain.Prediction{"wallet-8": leader, "wallet-2": astra, "wallet-3": online} {
				run := runFor(t, result, account)
				if dir := os.Getenv("DIRECT_ROUND_REQUEST_DIR"); dir != "" {
					phase := "before"
					if arrived {
						phase = "after"
					}
					raw, err := json.Marshal(run.Request)
					if err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(dir, phase+"-"+account+".json"), raw, 0600); err != nil {
						t.Fatal(err)
					}
				}
				wantID, wantHeld := "", 1
				if account == "wallet-8" {
					wantHeld = 0
				}
				if arrived {
					wantID, wantHeld = p.PredictionID, 0
					if len(run.Request.Predictions) != 1 || run.Request.Predictions[0].SourceMode() != p.SourceMode() || run.Request.Predictions[0].Outcomes[0].Probability != p.Outcomes[0].Probability {
						t.Fatalf("%s received another channel or probability: %+v", account, run.Request.Predictions)
					}
					t.Logf("%s source=%s model=%q first_outcome_probability=%g", account, p.SourceMode(), p.Model.Name, p.Outcomes[0].Probability)
				}
				if run.Error != nil || run.LeaderGated != wantHeld || predictionIDs(run.Request) != wantID || run.OrderSubmissionEnabled || len(run.Intents) > 0 {
					t.Fatalf("%s arrived=%v: %+v", account, arrived, run)
				}
				t.Logf("generation=%d market=%s account=%s leader_arrived=%v held=%d forwarded=%q submission=%v", k.generation, k.market, account, arrived, run.LeaderGated, predictionIDs(run.Request), run.OrderSubmissionEnabled)
			}
		}
	}
	if complete == 0 {
		t.Fatal("snapshot lacks a complete published Polymarket round for wallets 8, 2 and 3")
	}
}

func directReplayBody(t *testing.T) []byte {
	t.Helper()
	if path := os.Getenv("DIRECT_ROUND_SNAPSHOT_FILE"); path != "" {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("producer snapshot %s", path)
		return data
	}
	type wirePrediction struct {
		domain.Prediction
		GenerationID int64 `json:"generation_id"`
	}
	leader, astra, online := onlineRound()
	body, err := json.Marshal(map[string]any{
		"code": "LIVE_PREDICTION_SNAPSHOT_FOUND",
		"data": map[string]any{
			"schema_version": domain.PredictionSnapshotSchemaVersion, "snapshot_id": "predsnap-replay",
			"decision_at": runQueueDecisionAt, "completed_after": runQueueDecisionAt.Add(-3 * time.Hour), "generated_at": runQueueDecisionAt.Add(time.Second),
			"predictions": []wirePrediction{{leader, leader.GenerationID}, {astra, astra.GenerationID}, {online, online.GenerationID}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return body
}
