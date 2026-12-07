package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strings"
)

var eventFieldAllowlist = map[EventType]map[string]struct{}{
	EventRunQueued:              keySet("source", "trigger"),
	EventLeaseAcquired:          keySet("lease_expires_at", "lease_ttl_ms"),
	EventLeaseRenewed:           keySet("lease_expires_at", "lease_ttl_ms"),
	EventStepStarted:            keySet("step", "attempt"),
	EventLLMCallStarted:         keySet("model_id", "prompt_version", "attempt"),
	EventLLMCallCompleted:       keySet("model_id", "prompt_version", "input_tokens", "output_tokens", "latency_ms", "content", "cost_micros", "cost_status"),
	EventLLMCallRetrying:        keySet("attempt", "delay_ms", "status_code", "reason"),
	EventToolCallStarted:        keySet("tool_name", "args", "auth_ref"),
	EventToolTakeoverClaimed:    keySet("tool_name", "strategy", "from_fencing_token"),
	EventToolCallCompleted:      keySet("tool_name", "receipt", "auth_ref"),
	EventToolCallReconciling:    keySet("strategy", "attempt", "check", "tool_name"),
	EventToolCallFailed:         keySet("tool_name", "error", "error_code"),
	EventCheckpointSaved:        keySet("step_name", "covered_event_seq"),
	EventApprovalRequested:      keySet("approver_role", "reason", "auth_ref"),
	EventApprovalResolved:       keySet("approver_role", "required_role", "actual_role", "actual_approver", "decision", "reason"),
	EventRunNeedsReconciliation: keySet("reason", "tool_name", "step_name"),
	EventRunCompleted:           keySet("summary"),
	EventRunFailed:              keySet("error", "reason"),
	EventRunCancelled:           keySet("reason"),
}

var (
	bearerPattern   = regexp.MustCompile(`(?i)\bbearer\s+[a-z0-9._\-~+/]+=*`)
	skPattern       = regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{8,}\b`)
	kvSecretPattern = regexp.MustCompile(`(?i)\b(api_key|password|secret|token)=([^\s&]+)`)
	safeTokenKeySet = map[string]struct{}{
		"fencing_token":   {},
		"idempotency_key": {},
		"input_tokens":    {},
		"output_tokens":   {},
	}
)

func keySet(keys ...string) map[string]struct{} {
	m := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		m[k] = struct{}{}
	}
	return m
}

// decodeStrictJSON decodes a single JSON value using UseNumber to preserve arbitrary
// integer precision (avoiding float64 rounding on 64-bit IDs) and rejects trailing data.
func decodeStrictJSON(raw []byte, target any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(target); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidJSON, err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("%w: trailing non-whitespace tokens", ErrInvalidJSON)
	}
	return nil
}

// SanitizeEventPayload enforces the per-event-type field allowlist and recursive secret redaction
// at the persistence boundary while preserving exact JSON number precision.
func SanitizeEventPayload(eventType EventType, raw json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(`{}`), nil
	}
	var obj map[string]any
	if err := decodeStrictJSON(raw, &obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("%w: event payload must be a JSON object", ErrInvalidJSON)
	}

	allowed := eventFieldAllowlist[eventType]
	filtered := make(map[string]any, len(obj))
	for k, v := range obj {
		if allowed != nil {
			if _, ok := allowed[k]; !ok {
				continue
			}
		}
		if isSensitiveKeyWithValue(k, v) {
			filtered[k] = "[REDACTED]"
			continue
		}
		filtered[k] = redactValue(v)
	}

	encoded, err := json.Marshal(filtered)
	if err != nil {
		return nil, err
	}
	return encoded, nil
}

// SanitizeJSONObject validates a JSON object and recursively redacts sensitive keys and inline secrets,
// preserving 64-bit integer precision.
func SanitizeJSONObject(raw json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(`{}`), nil
	}
	var obj map[string]any
	if err := decodeStrictJSON(raw, &obj); err != nil {
		return nil, err
	}
	if obj == nil {
		return nil, fmt.Errorf("%w: expected JSON object", ErrInvalidJSON)
	}
	encoded, err := json.Marshal(redactValue(obj))
	if err != nil {
		return nil, err
	}
	return encoded, nil
}

// SanitizePendingWrites validates a JSON array and recursively redacts sensitive keys and inline secrets,
// preserving 64-bit integer precision.
func SanitizePendingWrites(raw json.RawMessage) (json.RawMessage, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return json.RawMessage(`[]`), nil
	}
	var arr []any
	if err := decodeStrictJSON(raw, &arr); err != nil {
		return nil, err
	}
	if arr == nil {
		return nil, fmt.Errorf("%w: expected JSON array", ErrInvalidJSON)
	}
	encoded, err := json.Marshal(redactValue(arr))
	if err != nil {
		return nil, err
	}
	return encoded, nil
}

// SanitizeErrorMessage strips inline credentials (Bearer tokens, sk-* keys, key=secret pairs)
// from error strings before persisting to runs.error_message or events.payload.
func SanitizeErrorMessage(msg string) string {
	if msg == "" {
		return ""
	}
	out := bearerPattern.ReplaceAllString(msg, "[REDACTED_BEARER]")
	out = skPattern.ReplaceAllString(out, "[REDACTED_KEY]")
	out = kvSecretPattern.ReplaceAllString(out, "$1=[REDACTED]")
	return out
}

// ExtractReceipt decodes the "receipt" object from a tool_call_completed event payload
// using UseNumber so 64-bit integer IDs are preserved across replay.
func ExtractReceipt(payload json.RawMessage) map[string]any {
	if len(bytes.TrimSpace(payload)) == 0 {
		return nil
	}
	var wrapper struct {
		Receipt map[string]any `json:"receipt"`
	}
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	if err := dec.Decode(&wrapper); err == nil {
		return wrapper.Receipt
	}
	return nil
}

// RedactPayload returns a copy of a JSON object map with sensitive keys and inline secrets masked.
func RedactPayload(raw map[string]any) json.RawMessage {
	if raw == nil {
		return json.RawMessage(`{}`)
	}
	encoded, err := json.Marshal(redactValue(raw))
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return encoded
}

func redactValue(v any) any {
	switch typed := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(typed))
		for k, val := range typed {
			if isSensitiveKeyWithValue(k, val) {
				out[k] = "[REDACTED]"
				continue
			}
			out[k] = redactValue(val)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = redactValue(item)
		}
		return out
	case string:
		return SanitizeErrorMessage(typed)
	case json.Number:
		return typed
	default:
		return v
	}
}

func isSensitiveKeyWithValue(key string, val any) bool {
	lower := strings.ToLower(key)
	if _, safe := safeTokenKeySet[lower]; safe {
		return false
	}
	if strings.HasSuffix(lower, "_tokens") && isNumericVal(val) {
		return false
	}
	for _, frag := range sensitiveKeyFragments {
		if strings.Contains(lower, frag) {
			return true
		}
	}
	return false
}

func isNumericVal(v any) bool {
	switch v.(type) {
	case json.Number, int, int32, int64, uint, uint32, uint64, float32, float64:
		return true
	default:
		return false
	}
}
