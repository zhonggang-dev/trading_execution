package accountpricehistory

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestLegacyStaleDoesNotDelayHourlyRefreshOrRepair(t *testing.T) {
	hour := time.Date(2026, 12, 16, 5, 0, 0, 0, time.UTC)
	now := hour.Add(time.Minute)
	a := testAsset()
	prior := hour.Add(-time.Hour)
	w := Window{Asset: a, From: prior, To: hour, RequiredAt: []time.Time{prior, hour}}
	for _, all := range []bool{true, false} {
		var series Series
		for _, at := range w.RequiredAt {
			series.Coverage = append(series.Coverage, Coverage{From: at, To: at, State: "missing", Reason: StalePMAsOf, FetchedAt: now})
		}
		store := &hourlyPriorityStore{hour: hour, memoryStore: memoryStore{targets: []Window{w}, data: Dataset{Series: map[string]Series{a.Key(): series}}}}
		var refresh, repair int
		source := sourceFunc(func(_ context.Context, job Window) (Result, error) {
			at := job.From
			c := Coverage{From: at, To: at, State: "complete", FetchedAt: now}
			if job.RefreshAt != nil && at.Equal(hour) {
				refresh++
				c.Reason = "hourly_refresh"
			} else if job.RefreshAt == nil && at.Equal(prior) {
				repair++
			} else {
				return Result{}, errors.New("unexpected job")
			}
			return Result{Window: job, Series: Series{Points: []Point{{At: at, Price: "0.89"}}, Coverage: []Coverage{c}}}, nil
		})
		report, err := Run(context.Background(), store, source, SyncOptions{Now: now, AllWindows: all, Workers: 1})
		if err != nil || refresh != 1 || repair != 1 || report.Saved != 2 || report.Missing != 0 {
			t.Fatal(all, report, err, refresh, repair)
		}
	}
}

type rejectStaleStore struct{ *memoryStore }

func (s rejectStaleStore) Save(context.Context, Result) error { return errors.New("write failed") }

func TestStaleNeverMasksOtherFailures(t *testing.T) {
	hour := time.Date(2026, 12, 16, 5, 0, 0, 0, time.UTC)
	now := hour.Add(time.Minute)
	for _, failure := range []string{"missing", "transport", "write", "hard-same-window", "kalshi", "range", "not-yet-checked"} {
		t.Run(failure, func(t *testing.T) {
			a := testAsset()
			if failure == "kalshi" {
				a.MarketSource = "KALSHI"
			}
			store := &memoryStore{data: Dataset{Series: map[string]Series{}}}
			var db Store = store
			if failure == "write" {
				db = rejectStaleStore{store}
			}
			for _, token := range []string{"quiet", "other", "good"} {
				a.TokenID = token
				store.targets = append(store.targets, Window{Asset: a, From: hour, To: hour, RequiredAt: []time.Time{hour}})
			}
			// Mixed groups must never cause the same successfully recorded
			// quiet hour to be sent to the repair path, even on backfill.
			quietCalls, goodCalls := 0, 0
			source := sourceFunc(func(_ context.Context, job Window) (Result, error) {
				c := Coverage{From: hour, To: hour, FetchedAt: now, State: "missing", Reason: StalePMAsOf}
				switch job.Asset.TokenID {
				case "good":
					goodCalls++
					return Result{Window: job, Series: Series{Points: []Point{{At: hour, Price: "0.6"}}, Coverage: []Coverage{{From: hour, To: hour, State: "complete", Reason: "hourly_refresh", FetchedAt: now}}}}, nil
				case "quiet":
					quietCalls++
				default:
					switch failure {
					case "transport":
						return Result{}, errors.New("network failed")
					case "missing":
						c.Reason = "missing_prices"
					case "range":
						c.From = hour.Add(-time.Minute)
					case "not-yet-checked":
						c.FetchedAt = hour.Add(-time.Minute)
					case "hard-same-window":
						return Result{Window: job, Series: Series{Coverage: []Coverage{c, {From: hour, To: hour, State: "missing", Reason: "missing_prices", FetchedAt: now}}}}, nil
					}
				}
				return Result{Window: job, Series: Series{Coverage: []Coverage{c}}}, nil
			})
			report, err := Run(context.Background(), db, source, SyncOptions{Now: now, AllWindows: true, Workers: 1})
			if err == nil || goodCalls == 0 {
				t.Fatal("reported success or skipped healthy asset", report, err)
			}
			switch failure {
			case "write":
				if report.Failed == 0 || report.Saved != 0 || report.StalePriceWindows != 0 {
					t.Fatal("failed writes counted as stale", report)
				}
			case "kalshi":
				if report.StalePriceWindows != 0 {
					t.Fatal("silenced a Kalshi gap", report)
				}
			default:
				if quietCalls != 1 || report.StalePriceWindows != 1 || report.Saved < 2 {
					t.Fatal("unexpected retry or stale count", quietCalls, report)
				}
			}
		})
	}
}

func TestPlanSplitsDenseSamplesAndDoesNotDuplicateRefresh(t *testing.T) {
	at := time.Date(2026, 11, 5, 10, 0, 0, 0, time.UTC)
	values := make([]time.Time, 10002)
	for i := range values {
		values[i] = at.Add(time.Duration(i) * time.Second)
	}
	w := Window{Asset: testAsset(), From: at, To: values[len(values)-1], RequiredAt: values}
	now := w.To.Add(time.Minute)
	jobs := Plan([]Window{w}, Dataset{}, now)
	count := make(map[time.Time]int)
	for _, job := range jobs {
		if len(job.RequiredAt) > 10000 {
			t.Fatal("oversized repair")
		}
		for _, t := range job.RequiredAt {
			count[t]++
		}
	}
	expected := make(map[time.Time]int)
	for _, v := range values {
		expected[v] = 1
	}
	if len(jobs) != 3 || !reflect.DeepEqual(count, expected) {
		t.Fatal("lost or duplicated samples", len(jobs), len(count))
	}
}
