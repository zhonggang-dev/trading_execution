package predictioninfra

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/UniPat-AI/trading_execution/internal/domain"
	"github.com/UniPat-AI/trading_execution/internal/port"
)

const maxResponseBytes = 32 << 20

// Params 表示后端使用的 Params 类型。
type Params struct {
	BaseURL     string
	BearerToken string
	HTTPClient  *http.Client
}

// Client 表示后端使用的 Client 类型。
type Client struct {
	baseURL     *url.URL
	bearerToken string
	httpClient  *http.Client
}

// New 校验依赖和配置后创建当前服务实例。
func New(params Params) (*Client, error) {
	baseURL, err := url.Parse(strings.TrimSpace(params.BaseURL))
	if err != nil || baseURL.Scheme == "" || baseURL.Host == "" {
		return nil, fmt.Errorf("prediction_infra base URL is invalid")
	}
	if strings.TrimSpace(params.BearerToken) == "" {
		return nil, fmt.Errorf("prediction_infra bearer token is required")
	}
	if params.HTTPClient == nil {
		params.HTTPClient = &http.Client{Timeout: 10 * time.Second}
	}
	return &Client{
		baseURL:     baseURL,
		bearerToken: strings.TrimSpace(params.BearerToken),
		httpClient:  params.HTTPClient,
	}, nil
}

// Snapshot 读取指定决策边界可见的预测快照。
func (client *Client) Snapshot(ctx context.Context, decisionAt time.Time, lookback time.Duration) (domain.PredictionSnapshot, error) {
	endpoint := client.baseURL.ResolveReference(&url.URL{Path: "/api/v1/live-predictions/snapshot"})
	query := endpoint.Query()
	query.Set("decision_at", decisionAt.UTC().Format(time.RFC3339Nano))
	query.Set("lookback_seconds", strconv.FormatInt(int64(lookback/time.Second), 10))
	endpoint.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return domain.PredictionSnapshot{}, fmt.Errorf("build prediction snapshot request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+client.bearerToken)
	request.Header.Set("Accept", "application/json")
	response, err := client.httpClient.Do(request)
	if err != nil {
		// Transport failures (refused, DNS, TLS, reset, timeout) are availability
		// failures; the original error stays wrapped for context checks.
		return domain.PredictionSnapshot{}, fmt.Errorf("%w: request prediction snapshot: %w", port.ErrPredictionSourceUnavailable, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return domain.PredictionSnapshot{}, fmt.Errorf("%w: read prediction snapshot response: %w", port.ErrPredictionSourceUnavailable, err)
	}
	if len(body) > maxResponseBytes {
		return domain.PredictionSnapshot{}, fmt.Errorf("prediction snapshot response exceeds %d bytes", maxResponseBytes)
	}
	if response.StatusCode != http.StatusOK {
		var failure struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &failure)
		statusErr := fmt.Errorf("prediction snapshot HTTP %d: %s: %s", response.StatusCode, failure.Code, failure.Message)
		if unavailableStatus(response.StatusCode) {
			return domain.PredictionSnapshot{}, fmt.Errorf("%w: %w", port.ErrPredictionSourceUnavailable, statusErr)
		}
		// 401/403 and every other 4xx are configuration or contract errors.
		return domain.PredictionSnapshot{}, statusErr
	}
	var envelope struct {
		Code string                    `json:"code"`
		Data domain.PredictionSnapshot `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return domain.PredictionSnapshot{}, fmt.Errorf("decode prediction snapshot response: %w", err)
	}
	if envelope.Code != "LIVE_PREDICTION_SNAPSHOT_FOUND" {
		return domain.PredictionSnapshot{}, fmt.Errorf("unexpected prediction snapshot response code %q", envelope.Code)
	}
	if err := decodePredictionRouting(body, envelope.Data.Predictions); err != nil {
		return domain.PredictionSnapshot{}, err
	}
	envelope.Data, err = envelope.Data.NormalizeVenueIdentities()
	if err != nil {
		return domain.PredictionSnapshot{}, fmt.Errorf("normalize prediction snapshot venue identity: %w", err)
	}
	if err := envelope.Data.Validate(decisionAt); err != nil {
		return domain.PredictionSnapshot{}, fmt.Errorf("validate prediction snapshot: %w", err)
	}
	return envelope.Data, nil
}

// unavailableStatus reports the HTTP statuses that mean the prediction source is
// temporarily unavailable: rate limiting and server-side failures.
func unavailableStatus(status int) bool {
	return status == http.StatusTooManyRequests || status >= 500
}

// A generation is optional evidence for cross-source BUYs only. Accept a
// single positive JSON integer without rounding it through float64 or
// coercing strings. Missing, malformed or duplicate evidence never unlocks
// a follower and must not prevent other markets or exits from running.
type roundEvidence struct {
	seen bool
	id   int64
}

func (e *roundEvidence) UnmarshalJSON(raw []byte) error {
	if e.seen {
		e.id = 0
		return nil
	}
	e.seen = true
	if len(raw) > 19 { // Decimal length of the maximum positive int64.
		return nil
	}
	if id, err := strconv.ParseInt(string(raw), 10, 64); err == nil && id > 0 {
		e.id = id
	}
	return nil
}

// Decode routing metadata separately because it is deliberately absent from
// the strategy wire format. Legacy snapshots use run 1 and lack round evidence.
func decodePredictionRouting(body []byte, predictions []domain.Prediction) error {
	var routing struct {
		Data struct {
			Predictions []struct {
				PredictionRun int           `json:"prediction_run"`
				GenerationID  roundEvidence `json:"generation_id"`
			} `json:"predictions"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &routing); err != nil {
		return fmt.Errorf("decode prediction snapshot routing (prediction_run, generation_id): %w", err)
	}
	if len(routing.Data.Predictions) != len(predictions) {
		return fmt.Errorf("decode prediction snapshot routing: prediction count mismatch")
	}
	for index, entry := range routing.Data.Predictions {
		run := entry.PredictionRun
		if run == 0 {
			run = 1
		}
		if run < 1 {
			return fmt.Errorf("prediction %q has invalid prediction_run %d", predictions[index].PredictionID, run)
		}
		predictions[index].PredictionRun = run
		predictions[index].GenerationID = entry.GenerationID.id
	}
	return nil
}
