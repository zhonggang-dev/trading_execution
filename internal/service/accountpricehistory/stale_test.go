package accountpricehistory

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

func TestStaleIsAReportedGapWithDailyRechecksAndNoDuplicateRefresh(t *testing.T) {
	hour := time.Date(2026, 12, 16, 5, 0, 0, 0, time.UTC)
	now := hour.Add(time.Minute)
	a := testAsset()
	w := Window{Asset: a, From: hour, To: hour, RequiredAt: []time.Time{hour}}
	for _, all := range []bool{true, false} {
		store := &hourlyPriorityStore{hour: hour, memoryStore: memoryStore{targets: []Window{w}, data: Dataset{Series: map[string]Series{}}}}
		opts := SyncOptions{Now: now, AllWindows: all, Workers: 1}
		calls := 0
		source := sourceFunc(func(_ context.Context, job Window) (Result, error) {
			calls++
			if job.RefreshAt == nil || !job.RefreshAt.Equal(hour) {
				return Result{}, errors.New("expected one official refresh")
			}
			return Result{Window: job, Series: Series{Coverage: []Coverage{{From: hour, To: hour, State: "missing", Reason: StalePMAsOf, FetchedAt: now}}}}, nil
		})
		run := func(want int) {
			t.Helper()
			calls = 0
			report, err := Run(context.Background(), store, source, opts)
			if err != nil || report.Planned != want || report.Saved != want || report.Missing != want || report.StalePriceWindows != want || report.Failed != 0 || calls != want {
				t.Fatal(all, report, err, calls)
			}
		}
		run(1)
		run(0)
		opts.RecheckStale = true
		run(1)
		if _, ok := PriceAt(store.data.Series[a.Key()], hour); ok {
			t.Fatal("stale point became available")
		}
		if jobs := Plan(store.targets, store.data, now.Add(24*time.Hour-time.Microsecond)); len(jobs) != 0 {
			t.Fatal("early touch", jobs)
		}
		if jobs := Plan(store.targets, store.data, now.Add(24*time.Hour)); len(jobs) != 1 || jobs[0].RefreshAt != nil || !jobs[0].From.Equal(hour) {
			t.Fatal("missing daily recheck", jobs)
		}
		target := w
		target.To = hour.Add(time.Hour)
		target.RequiredAt = []time.Time{hour, target.To}
		jobs := Plan([]Window{target}, store.data, now.Add(time.Hour))
		if len(jobs) != 1 || jobs[0].RefreshAt == nil || !jobs[0].RefreshAt.Equal(target.To) {
			t.Fatal("stale suppressed the next hour", jobs)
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
			report, err := Run(context.Background(), db, source, SyncOptions{Now: now, AllWindows: true, Workers: 1, RecheckStale: true})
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
