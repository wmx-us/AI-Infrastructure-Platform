package recovery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
)

// ToolProtocol selects the downstream HTTP transport wire format.
type ToolProtocol string

const (
	ToolProtocolREST       ToolProtocol = "rest"
	ToolProtocolMCPJSONRPC ToolProtocol = "mcp_jsonrpc"
)

// HTTPMCPConfig configures a production HTTP/MCP downstream tool executor driver.
type HTTPMCPConfig struct {
	Endpoint   string
	Protocol   ToolProtocol
	APIKey     string
	TenantID   string
	TraceID    string
	HTTPClient *http.Client
}

// HTTPMCPToolDriver adapts REST tool gateways and MCP JSON-RPC 2.0 servers to recovery.ToolDriver,
// enforcing idempotency-key propagation, timeout/cancellation mapping, and ambiguous failure detection.
type HTTPMCPToolDriver struct {
	cfg    HTTPMCPConfig
	client *http.Client
}

// NewHTTPMCPToolDriver constructs a production tool adapter for REST or MCP JSON-RPC endpoints.
func NewHTTPMCPToolDriver(cfg HTTPMCPConfig) *HTTPMCPToolDriver {
	cli := cfg.HTTPClient
	if cli == nil {
		cli = &http.Client{Timeout: 30 * time.Second}
	}
	if cfg.Protocol == "" {
		cfg.Protocol = ToolProtocolREST
	}
	cfg.Endpoint = strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/")
	return &HTTPMCPToolDriver{cfg: cfg, client: cli}
}

func (d *HTTPMCPToolDriver) newHTTPRequest(ctx context.Context, method, targetURL string, body []byte, req ToolRequest) (*http.Request, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	if req.IdempotencyKey != "" {
		httpReq.Header.Set("Idempotency-Key", req.IdempotencyKey)
	}
	if d.cfg.TraceID != "" {
		httpReq.Header.Set("X-Trace-ID", d.cfg.TraceID)
	}
	if d.cfg.TenantID != "" {
		httpReq.Header.Set("X-Tenant-ID", d.cfg.TenantID)
	}
	if d.cfg.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+d.cfg.APIKey)
	}
	return httpReq, nil
}

// Execute invokes the remote HTTP/MCP tool endpoint and distinguishes definite vs ambiguous failures.
func (d *HTTPMCPToolDriver) Execute(ctx context.Context, req ToolRequest) ToolOutcome {
	var payload any
	targetURL := d.cfg.Endpoint + "/tools/call"
	if d.cfg.Protocol == ToolProtocolMCPJSONRPC {
		targetURL = d.cfg.Endpoint
		payload = map[string]any{
			"jsonrpc": "2.0",
			"id":      req.IdempotencyKey,
			"method":  "tools/call",
			"params": map[string]any{
				"name":            req.ToolName,
				"arguments":       req.Args,
				"idempotency_key": req.IdempotencyKey,
				"run_id":          req.RunID,
				"step_name":       req.StepName,
			},
		}
	} else {
		payload = map[string]any{
			"run_id":          req.RunID,
			"step_name":       req.StepName,
			"tool_name":       req.ToolName,
			"idempotency_key": req.IdempotencyKey,
			"args":            req.Args,
		}
	}

	rawReq, err := json.Marshal(payload)
	if err != nil {
		return ToolOutcome{Err: err, Ambiguous: false}
	}
	httpReq, err := d.newHTTPRequest(ctx, http.MethodPost, targetURL, rawReq, req)
	if err != nil {
		return ToolOutcome{Err: err, Ambiguous: false}
	}
	resp, err := d.client.Do(httpReq)
	if err != nil {
		if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return ToolOutcome{Err: err, Ambiguous: false}
		}
		return ToolOutcome{Err: err, Ambiguous: true}
	}
	defer resp.Body.Close()

	rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 500 || resp.StatusCode == http.StatusRequestTimeout || resp.StatusCode == http.StatusTooManyRequests {
		return ToolOutcome{
			Err:       fmt.Errorf("downstream tool HTTP %d: %s", resp.StatusCode, domain.SanitizeErrorMessage(string(rawResp))),
			Ambiguous: true,
		}
	}
	if resp.StatusCode >= 400 {
		return ToolOutcome{
			Err:       fmt.Errorf("%w: downstream tool HTTP %d: %s", domain.ErrPermanentFailure, resp.StatusCode, domain.SanitizeErrorMessage(string(rawResp))),
			Ambiguous: false,
		}
	}

	var decoded map[string]any
	if err := json.Unmarshal(rawResp, &decoded); err != nil {
		return ToolOutcome{Err: fmt.Errorf("invalid tool receipt JSON: %w", err), Ambiguous: true}
	}
	if d.cfg.Protocol == ToolProtocolMCPJSONRPC {
		if rpcErr, hasErr := decoded["error"].(map[string]any); hasErr && rpcErr != nil {
			msg, _ := rpcErr["message"].(string)
			return ToolOutcome{
				Err:       fmt.Errorf("mcp tools/call error: %s", domain.SanitizeErrorMessage(msg)),
				Ambiguous: false,
			}
		}
		if resMap, ok := decoded["result"].(map[string]any); ok {
			decoded = resMap
		}
	} else if nested, ok := decoded["receipt"].(map[string]any); ok && len(nested) > 0 {
		decoded = nested
	}
	if len(decoded) == 0 {
		return ToolOutcome{Err: errors.New("empty downstream tool receipt"), Ambiguous: true}
	}
	return ToolOutcome{Receipt: decoded}
}

// Lookup queries the downstream receipt store or MCP tools/lookup endpoint by idempotency key.
func (d *HTTPMCPToolDriver) Lookup(ctx context.Context, req ToolRequest) LookupOutcome {
	var httpReq *http.Request
	var err error
	if d.cfg.Protocol == ToolProtocolMCPJSONRPC {
		rawReq, mErr := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.IdempotencyKey,
			"method":  "tools/lookup",
			"params": map[string]any{
				"name":            req.ToolName,
				"idempotency_key": req.IdempotencyKey,
			},
		})
		if mErr != nil {
			return LookupOutcome{Status: LookupStatusPendingOrUnknown, Err: mErr}
		}
		httpReq, err = d.newHTTPRequest(ctx, http.MethodPost, d.cfg.Endpoint, rawReq, req)
	} else {
		targetURL := d.cfg.Endpoint + "/tools/receipts/" + url.PathEscape(req.IdempotencyKey)
		httpReq, err = d.newHTTPRequest(ctx, http.MethodGet, targetURL, nil, req)
	}
	if err != nil {
		return LookupOutcome{Status: LookupStatusPendingOrUnknown, Err: err}
	}

	resp, err := d.client.Do(httpReq)
	if err != nil {
		return LookupOutcome{Status: LookupStatusPendingOrUnknown, Err: err}
	}
	defer resp.Body.Close()
	rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))

	if resp.StatusCode == http.StatusNotFound {
		return LookupOutcome{Status: LookupStatusConfirmedAbsent}
	}
	if resp.StatusCode >= 300 {
		return LookupOutcome{
			Status: LookupStatusPendingOrUnknown,
			Err:    fmt.Errorf("lookup HTTP %d: %s", resp.StatusCode, domain.SanitizeErrorMessage(string(rawResp))),
		}
	}

	var decoded map[string]any
	if err := json.Unmarshal(rawResp, &decoded); err != nil {
		return LookupOutcome{Status: LookupStatusPendingOrUnknown, Err: err}
	}
	if d.cfg.Protocol == ToolProtocolMCPJSONRPC {
		if resMap, ok := decoded["result"].(map[string]any); ok {
			decoded = resMap
		}
	}
	if status, _ := decoded["status"].(string); strings.EqualFold(status, "absent") || strings.EqualFold(status, "not_found") {
		return LookupOutcome{Status: LookupStatusConfirmedAbsent}
	}
	if nested, ok := decoded["receipt"].(map[string]any); ok && len(nested) > 0 {
		decoded = nested
	}
	if len(decoded) == 0 {
		return LookupOutcome{Status: LookupStatusPendingOrUnknown, Err: errors.New("empty lookup receipt")}
	}
	return LookupOutcome{Status: LookupStatusConfirmedApplied, Receipt: decoded}
}
