// Package llm provides an OpenAI/LiteLLM-compatible HTTP gateway client with
// TraceID propagation, HTTP 429 Retry-After + jittered exponential backoff,
// event logging, and OpenTelemetry GenAI span recording.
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

// ChatResponse returns model content and usage tokens.
type ChatResponse struct {
	Content      string
	InputTokens  int64
	OutputTokens int64
	Attempts     int
}

// GatewayClient calls an OpenAI-compatible AI gateway (e.g., LiteLLM / New API).
type GatewayClient struct {
	BaseURL    string
	APIKey     string
	HTTPClient *http.Client
	Policy     retry.Policy
	Store      store.RunStore
	Recorder   *telemetry.Recorder
	LeaseTTL   time.Duration
	Sleep      func(context.Context, time.Duration) error
	RNG        *rand.Rand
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

	var span *telemetry.ActiveSpan
	if c.Recorder != nil {
		span = c.Recorder.Start(telemetry.SpanInput{
			RunID:          req.RunID,
			TenantID:       req.TenantID,
			TraceID:        req.TraceID,
			ParentSpanID:   req.ParentSpanID,
			Name:           "gen_ai.chat",
			Kind:           domain.SpanKindLLM,
			StepName:       req.StepName,
			GenAISystem:    "openai_gateway",
			ModelID:        req.ModelID,
			PromptVersion:  req.PromptVersion,
			PricingVersion: req.PricingVersion,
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

		statusCode, retryAfter, respBody, callErr := c.doHTTP(ctx, httpClient, req.TraceID, bodyBytes)
		if callErr == nil && statusCode >= 200 && statusCode < 300 {
			var parsed struct {
				Choices []struct {
					Message ChatMessage `json:"message"`
				} `json:"choices"`
				Usage struct {
					PromptTokens     int64 `json:"prompt_tokens"`
					CompletionTokens int64 `json:"completion_tokens"`
				} `json:"usage"`
			}
			if decErr := json.Unmarshal(respBody, &parsed); decErr != nil {
				return ChatResponse{}, decErr
			}
			var content string
			if len(parsed.Choices) > 0 {
				content = parsed.Choices[0].Message.Content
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
								"input_tokens":   parsed.Usage.PromptTokens,
								"output_tokens":  parsed.Usage.CompletionTokens,
							}),
						},
					},
				}); err != nil {
					return ChatResponse{}, err
				}
			}
			if span != nil {
				_, _ = span.Finish(ctx, parsed.Usage.PromptTokens, parsed.Usage.CompletionTokens, 0, nil, map[string]any{"attempts": attempt + 1})
			}
			return ChatResponse{
				Content:      content,
				InputTokens:  parsed.Usage.PromptTokens,
				OutputTokens: parsed.Usage.CompletionTokens,
				Attempts:     attempt + 1,
			}, nil
		}

		retryable := callErr != nil || statusCode == http.StatusTooManyRequests || statusCode >= 500
		if callErr != nil {
			lastErr = callErr
		} else {
			lastErr = fmt.Errorf("gateway returned HTTP %d: %s", statusCode, domain.SanitizeErrorMessage(string(respBody)))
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
		_, _ = span.Finish(ctx, 0, 0, 0, lastErr, nil)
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
