package polymarket

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/domain"
	"github.com/UniPat-AI/trading_execution/internal/port"
	secp256k1ecdsa "github.com/decred/dcrd/dcrec/secp256k1/v4/ecdsa"
)

// Polygon tx 0xac3b4afd7b3c2a83e668d3be382c11d56f23064a9e6469d58cdb1a496ba64c7b.
// The exchange log records the order hash; the public ERC-7739 trailer in
// calldata independently records the domain separator and contents hash.
func TestExchangeV3PolygonOrderFilledVector(t *testing.T) {
	const wallet = "0x1010bf1b802ac6f3bd6d67d856e402324cc9d793"
	hashes, err := buildOrderHashes(orderDigestInput{
		ChainID: polygonChainID, Exchange: ExchangeV3Address, Salt: big.NewInt(1716791328803),
		Maker: wallet, Signer: wallet,
		TokenID:     "883257176218807957839034867543365112781614342381810078983233481965117112321",
		MakerAmount: "1250000", TakerAmount: "1329700", Side: 0, SignatureType: 3,
		Timestamp: 1797019426812, Metadata: zeroBytes32, Builder: zeroBytes32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if hex.EncodeToString(hashes.domainSeparator) != "466c63910185bbd55e8679264200c4e0abdcbb0c6264eb3d41d13326022e095b" ||
		hex.EncodeToString(hashes.contentsHash) != "ca4f1f6bb30327803e93982bd6ac5ae1162241c63fc20f30830ba811ba12c131" ||
		hex.EncodeToString(hashes.digest) != "a477389152680f3e6dde8cc36f1388a824de3044317d3f16b34859f136ae8f0c" {
		t.Fatalf("V3 hashes differ from Polygon receipt: domain=%x contents=%x order=%x", hashes.domainSeparator, hashes.contentsHash, hashes.digest)
	}
}

func TestExchangeForMarket(t *testing.T) {
	for _, tc := range []struct {
		version string
		negRisk bool
		want    string
	}{
		{"", false, StandardExchangeV2Address},
		{"", true, NegRiskExchangeV2Address},
		{"v1", false, StandardExchangeV2Address},
		{"v1", true, NegRiskExchangeV2Address},
		{"v2", false, ExchangeV3Address},
		{"v2", true, ExchangeV3Address},
	} {
		got, err := ExchangeForMarket(domain.MarketValidation{PolymarketVersion: tc.version, NegRisk: tc.negRisk})
		if err != nil || got != tc.want {
			t.Fatalf("exchange for version=%q negRisk=%t: got %s, %v, want %s", tc.version, tc.negRisk, got, err, tc.want)
		}
	}
	if _, err := ExchangeForMarket(domain.MarketValidation{PolymarketVersion: "v3"}); err == nil {
		t.Fatal("unexpected exchange for unknown market version")
	}
}

// The independent reference encodes the existing official SDK test order
// using 32-byte big-endian words and OpenSSL Keccak-256. Only the exchange
// address and domain version change. Both V2 market types must use this hash.
func TestPrepareExchangeV3DepositWallet(t *testing.T) {
	const deposit = "0x6F908B3B67b9F9C40413775fFf48b286aeF9a081"
	const orderID = "0x6b8caa59c2ffbb4e140091c7c7b7d71980ae3b60c9303dd406f6f2269f4d2143"
	const separator = "466c63910185bbd55e8679264200c4e0abdcbb0c6264eb3d41d13326022e095b"
	const contents = "7c4272366bf3e4292cfb49a47e9e3a386486bd1742aa8b06f09a499e62fcc072"
	outer, err := hex.DecodeString("b185eff34d54d0f63480c0435d6b29d14967db0863f4273a0d3d6eb360971a39")
	if err != nil {
		t.Fatal(err)
	}
	for _, negRisk := range []bool{false, true} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet {
				t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				http.Error(w, "unexpected", 400)
				return
			}
			switch r.URL.Path {
			case "/version":
				writeTestJSON(w, map[string]any{"version": 2})
			case "/tick-size":
				writeTestJSON(w, map[string]any{"minimum_tick_size": 0.01})
			case "/neg-risk":
				writeTestJSON(w, map[string]any{"neg_risk": negRisk})
			case "/balance-allowance":
				query := r.URL.Query()
				if query.Get("asset_type") != "COLLATERAL" || query.Get("signature_type") != "3" || query.Has("token_id") {
					t.Error("invalid collateral query")
				}
				writeTestJSON(w, map[string]any{"balance": "5150000", "allowances": map[string]string{ExchangeV3Address: "5150000"}})
			default:
				http.NotFound(w, r)
			}
		}))
		defer server.Close()
		client := newTestTradingClient(t, server.URL, time.UnixMilli(1776672000000))
		account, err := client.account(t.Context(), "account-1")
		if err != nil {
			t.Fatal(err)
		}
		account.FunderAddress = deposit
		account.SignatureType = SignatureTypePolyEIP1271
		client.credentials, err = NewStaticCredentialProvider([]TradingAccount{account})
		if err != nil {
			t.Fatal(err)
		}
		client.builder.random = bytes.NewReader([]byte{0, 0, 0, 0, 0, 0, 7})
		order := adapterOrder()
		order.MarketValidation.PolymarketVersion = "v2"
		order.MarketValidation.NegRisk = negRisk
		order.MarketValidation.TokenID = order.Intent.TokenID
		order.MarketValidation.BuyFeeReserve = &domain.BuyFeeReserve{
			Source: domain.BuyFeeReserveSourceVenueFeeSchedule, MaxFeePerShare: "0.015",
		}
		placement, post := preparedPayload(t, client, order)
		if placement.ExpectedVenueOrderID() != orderID || post.Order.SignatureType != 3 ||
			!strings.EqualFold(post.Order.Maker, deposit) || !strings.EqualFold(post.Order.Signer, deposit) ||
			post.Order.TokenID != order.Intent.TokenID {
			t.Fatalf("incorrect deposit identity or V3 order ID for negRisk=%v", negRisk)
		}
		sig, err := hex.DecodeString(strings.TrimPrefix(post.Order.Signature, "0x"))
		if err != nil || len(sig) != 317 || hex.EncodeToString(sig[65:129]) != separator+contents {
			t.Fatal("invalid ERC-7739 embedded domain or content hash")
		}
		pub, _, err := secp256k1ecdsa.RecoverCompact(append([]byte{sig[64]}, sig[:64]...), outer)
		if err != nil || "0x"+hex.EncodeToString(keccak256(pub.SerializeUncompressed()[1:])[12:]) != account.Signer.Address() {
			t.Fatal("signature did not recover the expected EOA from the V3 digest")
		}
	}
}

func TestExchangeV3BuyRequiresSpendAndFeeCoverage(t *testing.T) {
	for _, tc := range []struct {
		name, amount, balance, code string
	}{
		{"absent", "", "5200000", "CLOB_COLLATERAL_ALLOWANCE_INSUFFICIENT"},
		{"fee shortfall", "5199999", "5200000", "CLOB_COLLATERAL_ALLOWANCE_INSUFFICIENT"},
		{"balance shortfall", "5200000", "5199999", "CLOB_COLLATERAL_BALANCE_INSUFFICIENT"},
		{"exact coverage", "5200000", "5200000", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/balance-allowance" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				amounts := map[string]string{StandardExchangeV2Address: "1000000000"}
				if tc.amount != "" {
					amounts[ExchangeV3Address] = tc.amount
				}
				writeTestJSON(w, map[string]any{"balance": tc.balance, "allowances": amounts})
			}))
			defer server.Close()
			client := newTestTradingClient(t, server.URL, time.Now())
			client.maxBuyFeeRateBPS = "400"
			order := adapterOrder()
			order.MarketValidation.PolymarketVersion = "v2"
			wire := signedOrderV2{MakerAmount: "5000000", TakerAmount: "10000000"}
			err := client.checkExchangeV3Buy(t.Context(), order, wire)
			if tc.code == "" && err == nil {
				return
			}
			var venueErr *port.VenueError
			if !errors.As(err, &venueErr) || venueErr.Kind != port.VenueErrorRejected || venueErr.Code != tc.code {
				t.Fatalf("got %v, want %s", err, tc.code)
			}
		})
	}
}

func TestVersionedMarketValidationRoundTrip(t *testing.T) {
	order := adapterOrder()
	order.MarketValidation.PolymarketVersion = "v2"
	data, err := json.Marshal(order.MarketValidation)
	if err != nil {
		t.Fatal(err)
	}
	var got domain.MarketValidation
	if err := json.Unmarshal(data, &got); err != nil || got.PolymarketVersion != "v2" {
		t.Fatal("order market validation lost its protocol version")
	}
}

func TestPrepareRejectsUnverifiedLiveMarketVersionAndPosition(t *testing.T) {
	server := newIOCTestServer(t)
	defer server.Close()
	for _, version := range []string{"", "v3", "v2"} {
		client := newTestTradingClient(t, server.URL, time.Now())
		order := adapterOrder()
		order.MarketValidation.PolymarketVersion = version
		order.MarketValidation.TokenID = "98765"
		_, err := client.PreparePlace(t.Context(), order)
		want := "POLYMARKET_MARKET_VERSION_INVALID"
		if version == "v2" {
			want = "OUTCOME_TOKEN_MISMATCH"
		}
		var venueErr *port.VenueError
		if !errors.As(err, &venueErr) || venueErr.Code != want {
			t.Fatalf("version %q: got %v, want %s", version, err, want)
		}
	}
}
