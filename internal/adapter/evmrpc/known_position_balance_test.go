package evmrpc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGetKnownPositionBalanceUsesOneConfirmedBlockForBothLedgers(t *testing.T) {
	for _, tc := range []struct {
		name           string
		ctf, positions int64
		want           string
	}{
		{"CTF dust", 1750, 0, "0.00175"},
		{"PositionManager dust", 0, 1750, "0.00175"},
		{"absent on both", 0, 0, "0"},
		{"ambiguous", 1, 1, ""},
		{"CTF unavailable", -1, 1750, ""},
		{"PositionManager unavailable", 1750, -1, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var req struct {
					ID     uint64
					Method string
					Params []json.RawMessage
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					t.Error(err)
					return
				}
				var result string
				switch req.Method {
				case "eth_chainId":
					result = "0x89"
				case "eth_blockNumber":
					result = "0x240"
				case "eth_call":
					var call struct{ To, Data string }
					if len(req.Params) != 2 || json.Unmarshal(req.Params[0], &call) != nil || string(req.Params[1]) != "\"0x200\"" ||
						call.Data != "0x00fdd58e"+addressTopic(testMaker)[2:]+uint256Word(mustBigInt(testTokenID)) {
						t.Error("invalid balance request")
						return
					}
					var units int64
					switch call.To {
					case PolymarketConditionalTokensAddress:
						units = tc.ctf
					case "0x006f54f7f9a22e0000cc2ab60031000000ae9fef":
						units = tc.positions
					default:
						t.Error("unexpected token ledger")
						return
					}
					if units < 0 {
						result = "0x"
					} else {
						result = fmt.Sprintf("0x%064x", units)
					}
				default:
					t.Error("unexpected RPC method")
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
			}))
			defer server.Close()
			reader, err := NewOrderFilledEvidenceReader(OrderFilledEvidenceParams{RPCURL: server.URL, HTTPClient: server.Client(), RequiredConfirmations: 64})
			if err != nil {
				t.Fatal(err)
			}
			got, err := reader.GetKnownPositionBalance(context.Background(), testMaker, testTokenID)
			if (err != nil) != (tc.want == "") || string(got) != tc.want {
				t.Fatalf("unexpected balance %q, %v", got, err)
			}
		})
	}
}
