package polymarket

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/adapter/memory"
	"github.com/UniPat-AI/trading_execution/internal/domain"
	"github.com/UniPat-AI/trading_execution/internal/service/fillprocessor"
)

func TestValidateEventGrossAcceptsWallet6PriceBucketDifference(t *testing.T) {
	err := validateEventGross("30.147057", "0.34", "10.199999", "0.01", 6)
	if err != nil {
		t.Fatalf("wallet-6 finalized fill was rejected: %v", err)
	}
}

func TestValidateEventGrossRejectsMaterialMismatchWithDiagnostics(t *testing.T) {
	err := validateEventGross("30.147057", "0.34", "10", "0.01", 6)
	if err == nil {
		t.Fatal("material OrderFilled gross mismatch was accepted")
	}
	for _, evidence := range []string{
		"shares=30.147057", "price=0.34", "gross=10", "computed_gross=10.24999938",
		"difference=0.24999938", "tolerance=0.150736285", "tick_size=0.01",
	} {
		if !strings.Contains(err.Error(), evidence) {
			t.Fatalf("error %q omitted %q", err, evidence)
		}
	}
}

func TestApplyFillFeeEvidenceUsesActualEventFeeAndExponent(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleTaker)
	evidence := feeEvidence()
	result, err := applyFillFeeEvidence(
		fill,
		marketFeeSchedule{Rate: "0.25", Exponent: "2", TakerOnly: true},
		evidence,
		"0.01",
		evidence.ExchangeAddress,
		evidence.MakerAddress,
		zeroBytes32,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !result.GrossNotional.Equal("50") || !result.PlatformFee.Equal("1.5625") ||
		!result.TotalFee.Equal("1.5625") || !result.PlatformFeeRate.Equal("0.25") || !result.FeeExponent.Equal("2") ||
		result.FeeSource != domain.FeeSourcePolygonV2OrderFilled {
		t.Fatalf("event accounting = %#v", result)
	}
}

func TestApplyFillFeeEvidenceAcceptsProductionV2SellFeeQuantum(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleTaker)
	fill.Side = domain.SideSell
	fill.Shares = "5"
	fill.Price = "0.216"
	evidence := feeEvidence()
	evidence.Side = domain.SideSell
	evidence.MakerAmountBaseUnits = "5000000"
	evidence.TakerAmountBaseUnits = "1080000"
	evidence.TotalFeeBaseUnits = "33860"
	result, err := applyFillFeeEvidence(
		fill,
		marketFeeSchedule{Rate: "0.04", Exponent: "1", TakerOnly: true},
		evidence,
		"0.001",
		evidence.ExchangeAddress,
		evidence.MakerAddress,
		zeroBytes32,
	)
	if err != nil {
		t.Fatalf("production V2 sell fee was rejected: %v", err)
	}
	if !result.GrossNotional.Equal("1.08") || !result.PlatformFee.Equal("0.03386") ||
		!result.TotalFee.Equal("0.03386") {
		t.Fatalf("event accounting = %#v", result)
	}

	evidence.TotalFeeBaseUnits = "33870"
	if _, err := applyFillFeeEvidence(
		fill,
		marketFeeSchedule{Rate: "0.04", Exponent: "1", TakerOnly: true},
		evidence,
		"0.001",
		evidence.ExchangeAddress,
		evidence.MakerAddress,
		zeroBytes32,
	); err == nil {
		t.Fatal("half-up fee quantum was accepted instead of the protocol-truncated fee")
	}
}

func TestApplyFillFeeEvidenceUsesExactOrderFilledPriceForWallet7(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleTaker)
	fill.Shares = "40"
	fill.Price = "0.25"
	fill.TransactionHash = "0x" + strings.Repeat("a", 64)
	fill.VenueOrderID = "0x" + strings.Repeat("b", 64)
	evidence := feeEvidence()
	evidence.TransactionHash = fill.TransactionHash
	evidence.OrderHash = fill.VenueOrderID
	evidence.MakerAddress = "0x" + strings.Repeat("c", 40)
	evidence.BlockHash = "0x" + strings.Repeat("d", 64)
	evidence.MakerAmountBaseUnits = "9950000"
	evidence.TakerAmountBaseUnits = "40000000"
	evidence.TotalFeeBaseUnits = "298990"
	result, err := applyFillFeeEvidence(
		fill,
		marketFeeSchedule{Rate: "0.04", Exponent: "1", TakerOnly: true},
		evidence, "0.01", evidence.ExchangeAddress, evidence.MakerAddress, zeroBytes32,
	)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Price.Equal("0.24875") || !result.GrossNotional.Equal("9.95") ||
		!result.PlatformFee.Equal("0.29899") {
		t.Fatalf("wallet-7 chain settlement = %#v", result)
	}
	now := time.Now().UTC()
	result.Key = "fill-wallet-7"
	result.OrderID = "order-wallet-7"
	result.ExecutionAccountID = "wallet-7"
	result.MarketID = "market-wallet-7"
	result.Status = domain.FillStatusConfirmed
	result.MatchedAt = now
	result.ObservedAt = now
	result.ConfirmedAt = &now
	result.NetCashDelta = "-10.24899"
	if err := result.Normalize().ValidateAccounting(); err != nil {
		t.Fatalf("wallet-7 fill accounting: %v", err)
	}
	evidence.TotalFeeBaseUnits = "298980"
	if _, err := applyFillFeeEvidence(
		fill,
		marketFeeSchedule{Rate: "0.04", Exponent: "1", TakerOnly: true},
		evidence, "0.01", evidence.ExchangeAddress, evidence.MakerAddress, zeroBytes32,
	); err == nil {
		t.Fatal("incorrect chain fee was accepted for the exact settlement price")
	}
}

func TestApplyFillFeeEvidenceDigestIgnoresGrowingConfirmations(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleTaker)
	schedule := marketFeeSchedule{Rate: "0.25", Exponent: "2", TakerOnly: true}
	firstEvidence := feeEvidence()
	first, err := applyFillFeeEvidence(fill, schedule, firstEvidence, "0.01", firstEvidence.ExchangeAddress, firstEvidence.MakerAddress, zeroBytes32)
	if err != nil {
		t.Fatal(err)
	}
	secondEvidence := firstEvidence
	secondEvidence.Confirmations++
	second, err := applyFillFeeEvidence(fill, schedule, secondEvidence, "0.01", secondEvidence.ExchangeAddress, secondEvidence.MakerAddress, zeroBytes32)
	if err != nil {
		t.Fatal(err)
	}
	if first.RawPayloadSHA256 != second.RawPayloadSHA256 {
		t.Fatalf("confirmation growth changed raw digest: %s != %s", first.RawPayloadSHA256, second.RawPayloadSHA256)
	}
}

func TestApplyFillFeeEvidenceRequiresAllocationEvenWhenFeeIsZero(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleMaker)
	evidence := feeEvidence()
	evidence.TotalFeeBaseUnits = "0"
	evidence.BuilderFeeKnown = false
	_, err := applyFillFeeEvidence(
		fill,
		marketFeeSchedule{Rate: "0.25", Exponent: "2", TakerOnly: true},
		evidence,
		"0.01",
		evidence.ExchangeAddress,
		evidence.MakerAddress,
		zeroBytes32,
	)
	if err == nil {
		t.Fatal("zero fee without authoritative builder allocation was accepted")
	}

	evidence.BuilderFeeKnown = true
	result, err := applyFillFeeEvidence(
		fill,
		marketFeeSchedule{Rate: "0.25", Exponent: "2", TakerOnly: true},
		evidence,
		"0.01",
		evidence.ExchangeAddress,
		evidence.MakerAddress,
		zeroBytes32,
	)
	if err != nil || !result.TotalFee.Equal("0") || result.FeeSource == "" {
		t.Fatalf("verified zero-fee evidence = %#v, %v", result, err)
	}
}

func TestApplyFillFeeEvidenceFailsClosedOnAmountOrFeeMismatch(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleTaker)
	schedule := marketFeeSchedule{Rate: "0.25", Exponent: "2", TakerOnly: true}
	evidence := feeEvidence()
	evidence.TakerAmountBaseUnits = "99999999"
	if _, err := applyFillFeeEvidence(fill, schedule, evidence, "0.01", evidence.ExchangeAddress, evidence.MakerAddress, zeroBytes32); err == nil {
		t.Fatal("event shares inconsistent with CLOB shares were accepted")
	}
	evidence = feeEvidence()
	evidence.TotalFeeBaseUnits = "1562499"
	if _, err := applyFillFeeEvidence(fill, schedule, evidence, "0.01", evidence.ExchangeAddress, evidence.MakerAddress, zeroBytes32); err == nil {
		t.Fatal("event fee inconsistent with V2 schedule was accepted")
	}
}

func TestApplyFillFeeEvidenceDoesNotGuessPositiveBuilderFee(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleMaker)
	evidence := feeEvidence()
	evidence.BuilderCode = "0x1234"
	evidence.TotalFeeBaseUnits = "1000"
	evidence.BuilderFeeBaseUnits = "1000"
	// BuilderFeeRateBPS intentionally absent: OrderFilled proves only total fee.
	if _, err := applyFillFeeEvidence(
		fill,
		marketFeeSchedule{Rate: "0.25", Exponent: "2", TakerOnly: true},
		evidence,
		"0.01",
		evidence.ExchangeAddress,
		evidence.MakerAddress,
		"0x1234",
	); err == nil {
		t.Fatal("positive builder fee without authoritative builder rate was accepted")
	}
}

func feeEvidenceFill(role domain.LiquidityRole) domain.Fill {
	return domain.Fill{
		Venue: "polymarket", VenueFillID: "trade-1", VenueOrderID: "0xorder",
		TokenID: "7", Side: domain.SideBuy, LiquidityRole: role,
		Shares: "100", Price: "0.5", FeeRateBPS: "750", TransactionHash: "0xtx",
		RawPayloadSHA256: "clob-digest",
	}
}

func feeEvidence() FillFeeEvidence {
	return FillFeeEvidence{
		Source:               domain.FeeSourcePolygonV2OrderFilled,
		ExchangeAddress:      polygonExchangeV2,
		TransactionHash:      "0xtx",
		OrderHash:            "0xorder",
		MakerAddress:         "0xmaker",
		TokenID:              "7",
		BuilderCode:          zeroBytes32,
		Side:                 domain.SideBuy,
		MakerAmountBaseUnits: "50000000",
		TakerAmountBaseUnits: "100000000",
		TotalFeeBaseUnits:    "1562500",
		BuilderFeeBaseUnits:  "0",
		BuilderFeeKnown:      true,
		CollateralDecimals:   6,
		OutcomeTokenDecimals: 6,
		BlockNumber:          1,
		BlockHash:            "0xblock",
		Confirmations:        2,
		Finalized:            true,
	}
}

// TestSettlementEvidenceDigestShapeIsStable pins the digest of a fixed
// evidence payload. Every persisted execution_fills.raw_payload_sha256 was
// computed with this shape; a change here would make the ledger reject the
// re-observation of every already applied fill as an identity conflict.
func TestSettlementEvidenceDigestShapeIsStable(t *testing.T) {
	evidence := feeEvidence()
	evidence.Confirmations = 999
	evidence.Finalized = false
	if digest := settlementEvidenceDigest("clob-digest", evidence); digest != settlementEvidenceGoldenDigest {
		t.Fatalf("settlement evidence digest shape changed: %s", digest)
	}
}

const settlementEvidenceGoldenDigest = "62d0d4b8874ecd5231938d0be88792c28da2e8fb93e9b21d72be4b8f318d2b0d"

func TestApplyFillFeeEvidenceMarksShallowReceiptAsFinalityPendingMined(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleTaker)
	fill.Status = domain.FillStatusConfirmed
	confirmedAt := fill.MatchedAt
	fill.ConfirmedAt = &confirmedAt
	schedule := marketFeeSchedule{Rate: "0.25", Exponent: "2", TakerOnly: true}
	finalized := feeEvidence()
	final, err := applyFillFeeEvidence(fill, schedule, finalized, "0.01", finalized.ExchangeAddress, finalized.MakerAddress, zeroBytes32)
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != domain.FillStatusConfirmed || final.ConfirmedAt == nil {
		t.Fatalf("finalized evidence status = %s, want CONFIRMED with confirmed_at", final.Status)
	}

	shallow := finalized
	shallow.Finalized = false
	shallow.Confirmations = 1
	pending, err := applyFillFeeEvidence(fill, schedule, shallow, "0.01", shallow.ExchangeAddress, shallow.MakerAddress, zeroBytes32)
	if err != nil {
		t.Fatalf("shallow receipt must produce a finality-pending fill, got %v", err)
	}
	if pending.Status != domain.FillStatusMined || pending.ConfirmedAt != nil {
		t.Fatalf("shallow receipt fill = status %s confirmed_at %v, want MINED without confirmed_at", pending.Status, pending.ConfirmedAt)
	}
	if pending.SettlementEvidence == nil || pending.SettlementEvidence.Confirmations != 1 ||
		!pending.TotalFee.Equal(final.TotalFee) || !pending.GrossNotional.Equal(final.GrossNotional) {
		t.Fatalf("finality-pending fill lost exact money or evidence: %#v", pending)
	}
	if pending.RawPayloadSHA256 != final.RawPayloadSHA256 {
		t.Fatalf("finality-pending and finalized observations must share one identity digest: %s != %s", pending.RawPayloadSHA256, final.RawPayloadSHA256)
	}

	shallow.Confirmations = 0
	if _, err := applyFillFeeEvidence(fill, schedule, shallow, "0.01", shallow.ExchangeAddress, shallow.MakerAddress, zeroBytes32); err == nil {
		t.Fatal("evidence without any confirmation must fail closed")
	}
}

type captureLedger struct{ fill domain.Fill }

func (ledger *captureLedger) Record(_ context.Context, _ domain.Order, fill domain.Fill) (domain.FillApplication, error) {
	ledger.fill = fill
	return domain.FillApplication{Fill: fill, Applied: true}, nil
}
func (*captureLedger) GetFill(context.Context, string) (domain.Fill, error) {
	return domain.Fill{}, nil
}
func (*captureLedger) ListOrderFills(context.Context, string) ([]domain.Fill, error) { return nil, nil }

type noOrderFills struct{}

func (noOrderFills) ListOrderFills(context.Context, domain.Order) ([]domain.Fill, error) {
	return nil, nil
}

// TestApplyFillFeeEvidenceAcceptsNonTerminatingSettlementPrice 复现钱包 7 的 56 股成交：均价 9.9315/56 是无限小数，CLOB 给出的取整价对不上手续费，必须用精确分数价格验证链上手续费，并且结果能通过账本边界的手续费曲线复核。
func TestApplyFillFeeEvidenceAcceptsNonTerminatingSettlementPrice(t *testing.T) {
	fill := feeEvidenceFill(domain.LiquidityRoleTaker)
	fill.Shares = "56"
	fill.Price = "0.18"
	fill.TransactionHash = "0x" + strings.Repeat("a", 64)
	fill.VenueOrderID = "0x" + strings.Repeat("b", 64)
	evidence := feeEvidence()
	evidence.TransactionHash = fill.TransactionHash
	evidence.OrderHash = fill.VenueOrderID
	evidence.MakerAddress = "0x" + strings.Repeat("c", 40)
	evidence.BlockHash = "0x" + strings.Repeat("d", 64)
	evidence.MakerAmountBaseUnits = "9931500"
	evidence.TakerAmountBaseUnits = "56000000"
	evidence.TotalFeeBaseUnits = "326800"
	schedule := marketFeeSchedule{Rate: "0.04", Exponent: "1", TakerOnly: true}
	result, err := applyFillFeeEvidence(fill, schedule, evidence, "0.01", evidence.ExchangeAddress, evidence.MakerAddress, zeroBytes32)
	if err != nil {
		t.Fatalf("non-terminating settlement price was rejected: %v", err)
	}
	if !result.PlatformFee.Equal("0.3268") || !result.GrossNotional.Equal("9.9315") || !strings.HasPrefix(result.Price.String(), "0.17734821428571428") {
		t.Fatalf("settlement = price %s gross %s fee %s", result.Price, result.GrossNotional, result.PlatformFee)
	}

	// The ledger boundary re-derives the fee from the stored price.
	now := time.Now().UTC()
	result.OrderID, result.ExecutionAccountID, result.MarketID, result.Status = "order-w7", "wallet-7", "market", domain.FillStatusConfirmed
	result.MatchedAt, result.ObservedAt, result.ConfirmedAt = now, now, &now
	ledger := &captureLedger{}
	processor, err := fillprocessor.New(fillprocessor.Params{Orders: memory.NewOrderRepository(), Source: noOrderFills{}, Ledger: ledger})
	if err != nil {
		t.Fatal(err)
	}
	order := domain.Order{ID: "order-w7", VenueOrderID: fill.VenueOrderID, Intent: domain.OrderIntent{
		ExecutionAccountID: "wallet-7", MarketID: "market", TokenID: "7", Side: domain.SideBuy, Venue: "polymarket",
	}}
	if _, err := processor.Process(context.Background(), order, result); err != nil {
		t.Fatalf("ledger boundary rejected the fill: %v", err)
	}
	if !ledger.fill.NetCashDelta.Equal("-10.2583") {
		t.Fatalf("net cash delta = %s, want -10.2583", ledger.fill.NetCashDelta)
	}

	// A fee that is not the curve value at the exact price is still rejected.
	evidence.TotalFeeBaseUnits = "326700"
	if _, err := applyFillFeeEvidence(fill, schedule, evidence, "0.01", evidence.ExchangeAddress, evidence.MakerAddress, zeroBytes32); err == nil {
		t.Fatal("incorrect chain fee was accepted for a non-terminating settlement price")
	}
}

func TestFillEvidenceUsesTheValidatedExchange(t *testing.T) {
	for _, tc := range []struct {
		name, version     string
		negRisk           bool
		exchange, emitted string
		reject            bool
	}{
		{"legacy order", "", false, polygonExchangeV2, polygonExchangeV2, false},
		{"legacy neg risk", "v1", true, polygonNegRiskExchangeV2, polygonNegRiskExchangeV2, false},
		{"protocol v2", "v2", false, ExchangeV3Address, ExchangeV3Address, false},
		{"protocol v2 neg risk", "v2", true, ExchangeV3Address, ExchangeV3Address, false},
		{"wrong exchange", "v2", true, ExchangeV3Address, polygonNegRiskExchangeV2, true},
		{"unknown version", "v3", false, "", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			evidence := feeEvidence()
			evidence.ExchangeAddress = strings.ToLower(tc.emitted)
			client := TradingClient{feeEvidence: feeEvidenceSourceFunc(func(_ context.Context, req FillFeeEvidenceRequest) (FillFeeEvidence, error) {
				if tc.exchange == "" || !strings.EqualFold(req.ExpectedExchangeAddress, tc.exchange) {
					t.Fatalf("unexpected settlement exchange %q", req.ExpectedExchangeAddress)
				}
				return evidence, nil
			})}
			order := domain.Order{MarketValidation: &domain.MarketValidation{
				PolymarketVersion: tc.version, NegRisk: tc.negRisk, TickSize: "0.01", TokenID: "7",
			}}
			fill, err := client.attachFillFeeEvidence(context.Background(), TradingAccount{FunderAddress: evidence.MakerAddress},
				order, feeEvidenceFill(domain.LiquidityRoleTaker), marketFeeSchedule{Rate: "0.25", Exponent: "2", TakerOnly: true})
			if tc.reject {
				if err == nil {
					t.Fatal("accepted evidence from wrong exchange or unknown protocol")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if fill.SettlementEvidence == nil || fill.SettlementEvidence.ExchangeAddress != evidence.ExchangeAddress ||
				!fill.GrossNotional.Equal("50") || !fill.TotalFee.Equal("1.5625") {
				t.Fatalf("invalid settlement result %v", fill)
			}
		})
	}
}

func TestExchangeV3BuySettlesUsingEventCashAndFee(t *testing.T) {
	// Base-unit amounts and fee curve from Polygon block 98875947. Use the
	// service's zero-builder order to exercise the existing allocation proof.
	fill := feeEvidenceFill(domain.LiquidityRoleTaker)
	fill.Shares, fill.Price = "16.666667", "0.06"
	fill.TokenID = "1140732876728510006404695172818619422940939404401992753840793427573529903104"
	fill.TransactionHash = "0x" + strings.Repeat("a", 64)
	fill.VenueOrderID = "0x" + strings.Repeat("b", 64)
	evidence := feeEvidence()
	evidence.ExchangeAddress = strings.ToLower(ExchangeV3Address)
	evidence.MakerAddress = "0x" + strings.Repeat("c", 40)
	evidence.BlockHash = "0x" + strings.Repeat("d", 64)
	evidence.TransactionHash, evidence.OrderHash, evidence.TokenID = fill.TransactionHash, fill.VenueOrderID, fill.TokenID
	evidence.MakerAmountBaseUnits, evidence.TakerAmountBaseUnits, evidence.TotalFeeBaseUnits = "1000000", "16666667", "47000"
	result, err := applyFillFeeEvidence(fill,
		marketFeeSchedule{Rate: "0.05", Exponent: "1", TakerOnly: true}, evidence,
		"0.01", ExchangeV3Address, evidence.MakerAddress, zeroBytes32)
	if err != nil {
		t.Fatal(err)
	}
	if !result.GrossNotional.Equal("1") || !result.TotalFee.Equal("0.047") {
		t.Fatalf("cash=%s fee=%s", result.GrossNotional, result.TotalFee)
	}
	now := time.Now().UTC()
	result.Key, result.OrderID, result.ExecutionAccountID, result.MarketID = "fill-v3", "order-v3", "wallet-test", "market-v3"
	result.Status, result.ConfirmedAt, result.MatchedAt, result.ObservedAt = domain.FillStatusConfirmed, &now, now, now
	result.NetCashDelta = "-1.047"
	if err := result.Normalize().ValidateAccounting(); err != nil {
		t.Fatal(err)
	}
}

func TestOrderFilledMicroFees(t *testing.T) {
	for _, tt := range []struct {
		side                domain.Side
		shares, price       domain.Decimal
		maker, taker, units string
		fee                 domain.Decimal
	}{
		{domain.SideSell, "5", "0.995", "5000000", "4975000", "248", "0.000248"},
		{domain.SideBuy, "13", "0.75", "9750000", "13000000", "24375", "0.024375"},
		{domain.SideBuy, "19", "0.78", "14820000", "19000000", "32604", "0.032604"},
	} {
		fill := feeEvidenceFill(domain.LiquidityRoleTaker)
		fill.Side, fill.Shares, fill.Price = tt.side, tt.shares, tt.price
		e := feeEvidence()
		e.Side, e.MakerAmountBaseUnits, e.TakerAmountBaseUnits, e.TotalFeeBaseUnits = tt.side, tt.maker, tt.taker, tt.units
		apply := func() (domain.Fill, error) {
			return applyFillFeeEvidence(fill, marketFeeSchedule{Rate: "0.01", Exponent: "1", TakerOnly: true}, e, "0.001", e.ExchangeAddress, e.MakerAddress, zeroBytes32)
		}
		got, err := apply()
		if err != nil || !got.PlatformFee.Equal(tt.fee) || !got.TotalFee.Equal(tt.fee) {
			t.Errorf("fee %s: got %s, %v", tt.units, got.TotalFee, err)
		}
		e.TotalFeeBaseUnits = tt.units[:len(tt.units)-1] + "9"
		if _, err := apply(); err == nil {
			t.Errorf("wrong fee %s accepted", e.TotalFeeBaseUnits)
		}
	}
}
