// Package llm provides an OpenAI/LiteLLM-compatible HTTP gateway client with
// TraceID propagation, HTTP 429 Retry-After + jittered exponential backoff,
// pricing table resolution, event logging, and OpenTelemetry GenAI span recording.
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/retry"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/store"
	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/telemetry"
)

// ModelPricing defines micro-USD per 1M input/output tokens.
type ModelPricing struct {
	InputMicrosPer1M  int64
	OutputMicrosPer1M int64
}

// PricingKey identifies a priced (model_id, pricing_version) pair.
type PricingKey struct {
	ModelID        string
	PricingVersion string
}

// DefaultPricingTable returns built-in pricing rates for known demo/eval models.
func DefaultPricingTable() map[PricingKey]ModelPricing {
	return map[PricingKey]ModelPricing{
		{ModelID: "gpt-4.1-mini", PricingVersion: "2026-12"}: {InputMicrosPer1M: 400_000, OutputMicrosPer1M: 1_600_000},
		{ModelID: "gpt-4.1", PricingVersion: "2026-12"}:      {InputMicrosPer1M: 2_000_000, OutputMicrosPer1M: 8_000_000},
	}
}

// ComputeCostMicros computes micro-USD cost for token usage.
// Returns (0, false) when the model/pricing_version is unknown so callers record unknown_pricing.
func ComputeCostMicros(table map[PricingKey]ModelPricing, modelID, pricingVersion string, inTok, outTok int64) (int64, bool) {
	if table == nil {
		return 0, false
	}
	rate, ok := table[PricingKey{ModelID: modelID, PricingVersion: pricingVersion}]
	if !ok {
		return 0, false
	}
	inCost := (inTok * rate.InputMicrosPer1M) / 1_000_000
	outCost := (outTok * rate.OutputMicrosPer1M) / 1_000_000
	// Ensure non-zero token usage with a known non-zero rate does not round down to 0 micros.
	if inTok > 0 && rate.InputMicrosPer1M > 0 && inCost == 0 {
		inCost = 1
	}
	if outTok > 0 && rate.OutputMicrosPer1M > 0 && outCost == 0 {
		outCost = 1
	}
	return inCost + outCost, true
}

// ChatMessage represents a single OpenAI chat message.
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ChatRequest configures a completion call routed through the AI gateway.
type ChatRequest struct {
	RunID          string
	TenantID       string
	TraceID        string
	WorkerID       string
	FencingToken   int64
	StepName       string
	ParentSpanID   string
	ModelID        string
	PromptVersion  string
	PricingVersion string
	Messages       []ChatMessage
}

// ChatResponse returns model content, usage tokens, and pricing status.
type ChatResponse struct {
	Content      string
	InputTokens  int64
	OutputTokens int64
	CostMicros   int64
	CostKnown    bool
	Attempts     int
}

// GatewayClient calls an OpenAI-compatible AI gateway (e.g., LiteLLM / New API).
type GatewayClient struct {
	BaseURL      string
	APIKey       string
	HTTPClient   *http.Client
	Policy       retry.Policy
	PricingTable map[PricingKey]ModelPricing
	Store        store.RunStore
	Recorder     *telemetry.Recorder
	LeaseTTL     time.Duration
	Sleep        func(context.Context, time.Duration) error
	RNG          *rand.Rand
}

// ChatCompletions invokes /v1/chat/completions with HTTP 429 and transient 5xx exponential backoff.
func (c *GatewayClient) ChatCompletions(ctx context.Context, req ChatRequest) (ChatResponse, error) {
	policy := c.Policy
	if policy.MaxAttempts <= 0 {
		policy = retry.DefaultPolicy()
	}
	httpClient := c.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	sleepFn := c.Sleep
	if sleepFn == nil {
		sleepFn = sleepContext
	}

	callSpanID := telemetry.NewSpanID()
	workKey := fmt.Sprintf("llm:%s:%s:%s", req.RunID, req.StepName, callSpanID)

	var span *telemetry.ActiveSpan
	if c.Recorder != nil {
		span = c.Recorder.Start(telemetry.SpanInput{
			RunID:          req.RunID,
			TenantID:       req.TenantID,
			TraceID:        req.TraceID,
			SpanID:         callSpanID,
			ParentSpanID:   req.ParentSpanID,
			Name:           "gen_ai.chat",
			Kind:           domain.SpanKindLLM,
			StepName:       req.StepName,
			GenAISystem:    "openai_gateway",
			ModelID:        req.ModelID,
			PromptVersion:  req.PromptVersion,
			PricingVersion: req.PricingVersion,
			Attributes:     map[string]any{"work_key": workKey},
		})
	}

	if c.Store != nil && req.RunID != "" {
		if _, err := c.Store.CommitTransaction(ctx, store.CommitRequest{
			RunID:        req.RunID,
			WorkerID:     req.WorkerID,
			FencingToken: req.FencingToken,
			LeaseTTL:     c.LeaseTTL,
			Events: []store.NewEvent{
				{
					EventType: domain.EventLLMCallStarted,
					StepName:  req.StepName,
					Payload: domain.RedactPayload(map[string]any{
						"model_id":       req.ModelID,
						"prompt_version": req.PromptVersion,
						"attempt":        1,
						"work_key":       workKey,
						"span_id":        callSpanID,
					}),
				},
			},
		}); err != nil {
			if span != nil {
				_, _ = span.Finish(ctx, 0, 0, 0, err, nil)
			}
			return ChatResponse{}, err
		}
	}

	bodyBytes, err := json.Marshal(map[string]any{
		"model":    req.ModelID,
		"messages": req.Messages,
	})
	if err != nil {
		return ChatResponse{}, err
	}

	var lastErr error
	for attempt := 0; attempt < policy.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return ChatResponse{}, err
		}
		attemptStart := time.Now().UTC()

		statusCode, retryAfter, respBody, callErr := c.doHTTP(ctx, httpClient, req.TraceID, bodyBytes)
		if callErr == nil && statusCode >= 200 && statusCode < 300 {
			var parsed struct {
				Choices []struct {
					Message ChatMessage `json:"message"`
				} `json:"choices"`
				Usage *struct {
					PromptTokens     *int64 `json:"prompt_tokens"`
					CompletionTokens *int64 `json:"completion_tokens"`
				} `json:"usage"`
			}
			if decErr := json.Unmarshal(respBody, &parsed); decErr != nil {
				return ChatResponse{}, decErr
			}
			var content string
			if len(parsed.Choices) > 0 {
				content = parsed.Choices[0].Message.Content
			}

			var promptTok, compTok int64
			usagePresent := parsed.Usage != nil && parsed.Usage.PromptTokens != nil && parsed.Usage.CompletionTokens != nil
			if usagePresent {
				promptTok = *parsed.Usage.PromptTokens
				compTok = *parsed.Usage.CompletionTokens
			} else if parsed.Usage != nil {
				if parsed.Usage.PromptTokens != nil {
					promptTok = *parsed.Usage.PromptTokens
				}
				if parsed.Usage.CompletionTokens != nil {
					compTok = *parsed.Usage.CompletionTokens
				}
			}

			costMicros, costKnown := ComputeCostMicros(c.PricingTable, req.ModelID, req.PricingVersion, promptTok, compTok)
			costStatus := "unknown_pricing"
			if !usagePresent {
				costStatus = "unknown_usage"
				costKnown = false
			} else if costKnown {
				costStatus = "priced"
			}

			if c.Store != nil && req.RunID != "" {
				if _, err := c.Store.CommitTransaction(ctx, store.CommitRequest{
					RunID:        req.RunID,
					WorkerID:     req.WorkerID,
					FencingToken: req.FencingToken,
					LeaseTTL:     c.LeaseTTL,
					Events: []store.NewEvent{
						{
							EventType: domain.EventLLMCallCompleted,
							StepName:  req.StepName,
							Payload: domain.RedactPayload(map[string]any{
								"model_id":       req.ModelID,
								"prompt_version": req.PromptVersion,
								"input_tokens":   promptTok,
								"output_tokens":  compTok,
								"cost_micros":    costMicros,
								"cost_status":    costStatus,
								"latency_ms":     time.Since(attemptStart).Milliseconds(),
								"content":        content,
								"work_key":       workKey,
								"span_id":        callSpanID,
							}),
						},
					},
				}); err != nil {
					// Gateway HTTP 2xx already incurred real token usage; flush the billable span
					// using a non-cancelled context so takeover reconciliation never drops it.
					if span != nil {
						persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
						_, _ = span.Finish(persistCtx, promptTok, compTok, costMicros, nil, map[string]any{
							"attempts":            attempt + 1,
							"cost_status":         costStatus,
							"work_key":            workKey,
							"event_commit_failed": true,
						})
						cancel()
					}
					return ChatResponse{}, err
				}
			}
			if span != nil {
				if _, spanErr := span.Finish(ctx, promptTok, compTok, costMicros, nil, map[string]any{
					"attempts":    attempt + 1,
					"cost_status": costStatus,
					"work_key":    workKey,
				}); spanErr != nil {
					return ChatResponse{}, spanErr
				}
			}
			return ChatResponse{
				Content:      content,
				InputTokens:  promptTok,
				OutputTokens: compTok,
				CostMicros:   costMicros,
				CostKnown:    costKnown,
				Attempts:     attempt + 1,
			}, nil
		}

		retryable := callErr != nil || statusCode == http.StatusTooManyRequests || statusCode >= 500
		if callErr != nil {
			lastErr = callErr
		} else {
			baseErr := fmt.Errorf("gateway returned HTTP %d: %s", statusCode, domain.SanitizeErrorMessage(string(respBody)))
			if !retryable {
				lastErr = fmt.Errorf("%w: %v", domain.ErrPermanentFailure, baseErr)
			} else {
				lastErr = baseErr
			}
		}
		if !retryable || attempt+1 >= policy.MaxAttempts {
			break
		}

		delay := policy.Delay(attempt, c.RNG)
		if retryAfter > delay {
			delay = retryAfter
		}

		if c.Store != nil && req.RunID != "" {
			if _, commitErr := c.Store.CommitTransaction(ctx, store.CommitRequest{
				RunID:        req.RunID,
				WorkerID:     req.WorkerID,
				FencingToken: req.FencingToken,
				LeaseTTL:     c.LeaseTTL,
				Events: []store.NewEvent{
					{
						EventType: domain.EventLLMCallRetrying,
						StepName:  req.StepName,
						Payload: domain.RedactPayload(map[string]any{
							"attempt":     attempt + 1,
							"delay_ms":    delay.Milliseconds(),
							"status_code": statusCode,
							"reason":      domain.SanitizeErrorMessage(lastErr.Error()),
						}),
					},
				},
			}); commitErr != nil {
				return ChatResponse{}, commitErr
			}
		}

		if err := sleepFn(ctx, delay); err != nil {
			return ChatResponse{}, err
		}
	}

	if span != nil {
		_, _ = span.Finish(ctx, 0, 0, 0, lastErr, map[string]any{"cost_status": "error"})
	}
	if lastErr == nil {
		lastErr = errors.New("gateway completion failed")
	}
	return ChatResponse{}, lastErr
}

func (c *GatewayClient) doHTTP(ctx context.Context, client *http.Client, traceID string, body []byte) (int, time.Duration, []byte, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return 0, 0, nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	if traceID != "" {
		httpReq.Header.Set("X-Trace-ID", traceID)
	}

	resp, err := client.Do(httpReq)
	if err != nil {
		return 0, 0, nil, err
	}
	defer resp.Body.Close()

	respBytes, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	var retryAfter time.Duration
	if ra := resp.Header.Get("Retry-After"); ra != "" {
		if secs, parseErr := strconv.Atoi(ra); parseErr == nil && secs > 0 {
			retryAfter = time.Duration(secs) * time.Second
		}
	}
	return resp.StatusCode, retryAfter, respBytes, nil
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
