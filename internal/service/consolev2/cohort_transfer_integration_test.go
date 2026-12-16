package consolev2

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func cohortTransferFixture(t *testing.T) (performanceFixture, time.Time) {
	f := cohortFixture(t)
	at := f.now.Add(-time.Hour)
	f.cohortLot(t, "moved", "25", "0", "3.35", "0.0131", at.Add(-time.Hour))
	f.cohortSell(t, "moved", "sale", "24.9918", "7", "0.01", at.Add(-time.Minute))
	f.exec(t, `UPDATE position_lots SET closed_at=$1,neg_risk=false WHERE lot_id='moved'`, at)
	f.exec(t, `UPDATE execution_accounts SET wallet_address='0x'||repeat(CASE WHEN execution_account_id='pm' THEN 'a' ELSE 'b' END,40)`)
	f.exec(t, `CREATE TEMP TABLE execution_external_position_baseline_amendments AS SELECT * FROM execution_external_position_baseline_amendments WITH NO DATA`)
	f.exec(t, `INSERT INTO execution_external_position_baseline_amendments
  (amendment_id, execution_account_id,token_id,condition_id,outcome_index,outcome_name,neg_risk,kind,shares,observed_at,evidence)
 SELECT 'transfer:137:0x'||repeat('c',64)||':704','flat','t','c',0,'Yes',false,'ADD_RESIDUAL',0.0082,l.closed_at,
 jsonb_build_object('chain_id',137,'wallet_address','0x'||repeat('b',40),'block_number',99,'chain_shares','0.0082',
 'block_hash','0x'||repeat('d',64),'transaction_hash','0x'||repeat('c',64),'log_index',704,
 'contract','0x4d97dcd97ec945f40cf65f87097ace5ea0476045','event','TransferSingle','from','0x'||repeat('a',40),
 'to','0x'||repeat('b',40),'units',8200,'token_id','t','source_account','pm','source_after','0',
 'source_lot_before',to_jsonb(l)||'{"remaining_shares":0.0082,"remaining_cost":0.0011030968,"status":"OPEN","closed_at":null}'::jsonb,
 'source_position_before',jsonb_build_object('execution_account_id','pm','market_id','m','condition_id','c','token_id','t','outcome_index',0,
 'outcome_name','Yes','total_shares',0.0082,'available_shares',0.0082,'reserved_shares',0,'lifecycle_status','OPEN','cost_basis',0.0011030968),
 'source_shares_delta',-0.0082,'source_cost_delta',-0.0011030968,'transferred_basis',0.0011030968,'cash_delta',0,'realized_pnl_delta',0)
 FROM position_lots l WHERE l.lot_id='moved'`)
	return f, at
}

func TestCohortResidualTransferAtBoundary(t *testing.T) {
	f, at := cohortTransferFixture(t)
	from := at.Add(-2 * time.Hour)
	for _, end := range []time.Time{at.Add(-time.Microsecond), at, at.Add(time.Minute)} {
		got, err := f.reader.CohortMetricFacts(context.Background(), CohortFilter{ExecutionAccountID: "pm", OpeningFrom: &from, OpeningTo: &end})
		if err != nil || len(got.Accounts) != 1 || len(got.UnavailableAccounts) != 0 {
			t.Fatalf("expected a complete source account, got %v, %v", got.UnavailableAccounts, err)
		}
		lot := got.Replay["pm"].Lots[0]
		performanceAmount(t, got.Accounts[0].Metrics.RealizedPnL, "3.6510988")
		performanceAmount(t, got.Cohorts["pm"].BuyFees, "0.0131")
		performanceAmount(t, got.Cohorts["pm"].SellFees, "0.01")
		if end.Before(at) {
			if len(lot.Dispositions) != 1 || len(got.Accounts[0].Assets) != 1 {
				t.Fatal("future transfer changed earlier holdings")
			}
			performanceAmount(t, lot.RemainingShares, "0.0082")
		} else {
			if len(lot.Dispositions) != 2 || len(got.Accounts[0].Assets) != 0 || !lot.Dispositions[1].TransferOut || !lot.Dispositions[1].At.Equal(at) {
				t.Fatal("transfer missing")
			}
			performanceAmount(t, lot.Dispositions[1].GrossProceeds, "0")
			performanceAmount(t, lot.RemainingShares, "0")
		}
	}
}

func TestCohortResidualTransferRequiresUniqueConsistentEvidence(t *testing.T) {
	f, _ := cohortTransferFixture(t)
	f.exec(t, `CREATE TEMP TABLE saved_transfer AS TABLE execution_external_position_baseline_amendments`)
	for i, change := range []string{
		"UPDATE execution_external_position_baseline_amendments SET shares=.0081",
		"UPDATE execution_external_position_baseline_amendments SET token_id='wrong'",
		"UPDATE execution_external_position_baseline_amendments SET observed_at=observed_at + interval '1 s'",
		"UPDATE execution_external_position_baseline_amendments SET execution_account_id='pm'",
		"UPDATE execution_external_position_baseline_amendments SET evidence=evidence||'{\"source_account\":\"flat\"}'",
		"UPDATE execution_external_position_baseline_amendments SET evidence=evidence||'{\"cash_delta\":1}'",
		"UPDATE execution_external_position_baseline_amendments SET evidence=evidence||'{\"transferred_basis\":\"invalid\"}'",
		"UPDATE execution_external_position_baseline_amendments SET evidence=evidence||'{\"source_position_before\":{}}'",
		"UPDATE execution_external_position_baseline_amendments SET evidence=evidence-'transaction_hash'",
		"INSERT INTO execution_external_position_baseline_amendments SELECT * FROM saved_transfer",
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			f.exec(t, "DELETE FROM execution_external_position_baseline_amendments")
			f.exec(t, "INSERT INTO execution_external_position_baseline_amendments SELECT * FROM saved_transfer")
			f.exec(t, change)
			got, err := f.reader.CohortMetricFacts(context.Background(), CohortFilter{AccountScope: "all"})
			if err != nil || len(got.Accounts) != 2 || len(got.UnavailableAccounts) != 1 || got.UnavailableAccounts[0].ExecutionAccountID != "pm" || got.UnavailableAccounts[0].Reason != "missing_disposition_evidence" {
				t.Fatal("invalid transfer not isolated", err, got.UnavailableAccounts)
			}
		})
	}
}
