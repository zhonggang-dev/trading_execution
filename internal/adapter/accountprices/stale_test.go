package accountprices

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	h "github.com/UniPat-AI/trading_execution/internal/service/accountpricehistory"
)

func TestPMCarryRequiresFreshAsOfEvidence(t *testing.T) {
	at := time.Date(2026, 12, 16, 5, 0, 0, 0, time.UTC)
	old := at.Add(-24*time.Hour - 50*time.Second)
	sample := func(ts time.Time, r int) string {
		return fmt.Sprintf(`{"data":[{"price":0.005,"timestamp":%d,"resolution_seconds":%d}],"pagination":{"has_more":false}}`, ts.Unix(), r)
	}
	for _, tc := range []struct {
		name, body   string
		reason       string
		hard, priced bool
	}{
		{"over 24h", sample(old, 0), "", false, true},
		{"ambiguous", fmt.Sprintf(`{"data":[{"price":0.5,"timestamp":%d,"resolution_seconds":0},{"price":0.6,"timestamp":%d,"resolution_seconds":0}],"pagination":{"has_more":false}}`, old.Unix(), old.Unix()), "", true, false},
		{"exactly 24h", sample(at.Add(-24*time.Hour), 0), "", false, true},
		{"no answer", `{"data":[],"pagination":{"has_more":false}}`, "missing_prices", false, false},
		{"coarse", sample(old, 3600), "missing_prices", false, false},
		{"failed settlement read", sample(old, 0), "", true, false},
		{"future", sample(at.Add(time.Second), 0), "", true, false},
		{"bad value", fmt.Sprintf(`{"data":[{"price":2,"timestamp":%d,"resolution_seconds":0}],"pagination":{"has_more":false}}`, old.Unix()), "", true, false},
		{"incomplete", `{"data":[],"pagination":{"has_more":true}}`, "", true, false},
		{"missing resolution", fmt.Sprintf(`{"data":[{"price":0.005,"timestamp":%d}],"pagination":{"has_more":false}}`, old.Unix()), "", true, false},
		{"missing pagination", fmt.Sprintf(`{"data":[{"price":0.005,"timestamp":%d,"resolution_seconds":0}]}`, old.Unix()), "", true, false},
		{"transport", sample(old, 0), "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src, close := fixtureSource(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v2/resolutions" {
					if tc.name == "failed settlement read" {
						http.Error(w, "unavailable", 401)
						return
					}
					fmt.Fprint(w, `{"data":[]}`)
					return
				}
				if tc.name == "transport" {
					http.Error(w, "unauthorized", 401)
					return
				}
				fmt.Fprint(w, tc.body)
			})
			defer close()
			for _, refresh := range []bool{false, true} {
				job := h.Window{Asset: pmAsset(), From: at, To: at, RequiredAt: []time.Time{at}}
				seed := h.Series{Points: []h.Point{{At: old, Price: "0.005", Source: "PM_HISTORY", ResolutionSeconds: 0}}}
				if refresh {
					job.RefreshAt = &at
				}
				result, err := src.FetchWithSeries(context.Background(), job, seed)
				if (err != nil) != tc.hard {
					t.Fatalf("refresh %v: unexpected error %v", refresh, err)
				}
				if err != nil {
					continue
				}
				if len(result.Series.Coverage) != 1 {
					t.Fatal(result)
				}
				c := result.Series.Coverage[0]
				_, priced := h.PriceAt(result.Series, at)
				if priced != tc.priced || (tc.priced && c.State != "complete") || (!tc.priced && (c.State != "missing" || c.Reason != tc.reason)) {
					t.Fatalf("refresh=%v got %+v, priced=%t", refresh, c, priced)
				}
				if !tc.priced {
					for _, p := range result.Series.Points {
						if p.ValidUntil != nil {
							t.Fatal("extended stale price")
						}
					}
				}
			}
		})
	}
}

func TestPMStaleRejectsUnverifiedResolutionOrLaterEvidence(t *testing.T) {
	at := time.Date(2026, 12, 16, 5, 0, 0, 0, time.UTC)
	old := at.Add(-24*time.Hour - 50*time.Second)
	for _, body := range []string{
		`{"data":[],"pagination":{"has_more":true}}`,
		`{"data":[{"condition_id":"different","status":"resolved"}]}`,
		`{"data":[{"condition_id":"condition","status":true}]}`,
		`{"data":[{"condition_id":"condition","status":123}]}`,
		`{"data":[{"condition_id":"condition","status":{}}]}`,
		`{"data":[{"condition_id":"condition","status":" "}]}`,
		`{"data":[{"condition_id":"condition","status":"resolved "}]}`,
		`{"data":[{"condition_id":"condition","status":"resolved"}]}`,
		`{"data":[]}`,
	} {
		t.Run(body, func(t *testing.T) {
			src, close := fixtureSource(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v2/resolutions" {
					fmt.Fprint(w, body)
					return
				}
				fmt.Fprintf(w, `{"data":[{"price":0.51,"timestamp":%d,"resolution_seconds":0}],"pagination":{"has_more":false}}`, old.Unix())
			})
			defer close()
			for _, refresh := range []bool{false, true} {
				job := h.Window{Asset: pmAsset(), From: at, To: at, RequiredAt: []time.Time{at}}
				seed := h.Series{Points: []h.Point{{At: at.Add(-2 * time.Hour), Price: "0.3", ResolutionSeconds: 3600, Source: "PM_HISTORY"}}}
				if refresh {
					job.RefreshAt = &at
				}
				result, err := src.FetchWithSeries(context.Background(), job, seed)
				if body != `{"data":[]}` {
					if err == nil {
						t.Fatal("malformed resolution accepted")
					}
					continue
				}
				if err != nil || len(result.Series.Coverage) != 1 || result.Series.Coverage[0].Reason != "missing_prices" {
					t.Fatal("contradictory observation silenced", err, result)
				}
			}
		})
	}
}

func TestPMCarriedPriceCannotCoverALaterUnverifiedSample(t *testing.T) {
	at := time.Date(2026, 12, 16, 5, 0, 0, 0, time.UTC)
	later := at.Add(time.Hour)
	old := at.Add(-25 * time.Hour)
	src, close := fixtureSource(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v2/resolutions" {
			fmt.Fprint(w, `{"data":[]}`)
			return
		}
		if r.URL.Query().Get("as_of") == fmt.Sprint(later.Unix()) {
			fmt.Fprint(w, `{"data":[],"pagination":{"has_more":false}}`)
			return
		}
		fmt.Fprintf(w, `{"data":[{"price":0.51,"timestamp":%d,"resolution_seconds":0}],"pagination":{"has_more":false}}`, old.Unix())
	})
	defer close()
	job := h.Window{Asset: pmAsset(), From: at, To: later, RequiredAt: []time.Time{at, later}}
	seed := h.Series{Points: []h.Point{{At: old, Price: "0.51", ResolutionSeconds: 0, Source: "PM_HISTORY"}}}
	result, err := src.FetchWithSeries(context.Background(), job, seed)
	c := result.Series.Coverage
	if err != nil || len(c) != 1 || c[0].Reason != "missing_prices" {
		t.Fatal("ordinary gap hidden", err, result)
	}
	if p, ok := h.PriceAt(result.Series, at); !ok || p.ValidUntil == nil || !p.ValidUntil.Equal(at) {
		t.Fatal("missing verified carry", p)
	}
	if _, ok := h.PriceAt(result.Series, later); ok {
		t.Fatal("extended beyond the verified sample")
	}
}
