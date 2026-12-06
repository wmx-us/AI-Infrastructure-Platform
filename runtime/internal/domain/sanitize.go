package domain

import (
	"encoding/json"
	"regexp"
	"strings"
)

var eventFieldAllowlist = map[EventType]map[string]struct{}{
	EventRunQueued:              keySet("source", "trigger"),
	EventLeaseAcquired:          keySet("lease_expires_at", "lease_ttl_ms"),
	EventLeaseRenewed:           keySet("lease_expires_at", "lease_ttl_ms"),
	EventStepStarted:            keySet("step", "attempt"),
	EventLLMCallStarted:         keySet("model_id", "prompt_version", "attempt"),
	EventLLMCallCompleted:       keySet("model_id", "prompt_version", "input_tokens", "output_tokens", "latency_ms"),
	EventLLMCallRetrying:        keySet("attempt", "delay_ms", "status_code", "reason"),
	EventToolCallStarted:        keySet("tool_name", "args", "auth_ref"),
	EventToolCallCompleted:      keySet("tool_name", "receipt", "auth_ref"),
	EventToolCallReconciling:    keySet("strategy", "attempt", "check", "tool_name"),
	EventToolCallFailed:         keySet("tool_name", "error", "error_code"),
	EventCheckpointSaved:        keySet("step_name", "covered_event_seq"),
	EventApprovalRequested:      keySet("approver_role", "reason", "auth_ref"),
	EventApprovalResolved:       keySet("approver_role", "decision", "reason"),
	EventRunNeedsReconciliation: keySet("reason", "tool_name", "step_name"),
	EventRunCompleted:           keySet("summary"),
	EventRunFailed:              keySet("error", "reason"),
	EventRunCancelled:           keySet("reason"),
}

var (
	bearerPattern    = regexp.MustCompile(`(?i)\bbearer\s+[a-z0-9._\-~+/]+=*`)
	skPattern        = regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{8,}\b`)
	kvSecretPattern  = regexp.MustCompile(`(?i)\b(api_key|password|secret|token)=([^\s&]+)`)
	safeTokenKeyList = map[string]struct{}{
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

// SanitizeEventPayload enforces the per-event-type field allowlist and recursive secret redaction
// at the persistence boundary. Disallowed top-level fields are stripped.
func SanitizeEventPayload(eventType EventType, raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(`{}`)
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return json.RawMessage(`{}`)
	}

	allowed := eventFieldAllowlist[eventType]
	filtered := make(map[string]any, len(obj))
	for k, v := range obj {
		if allowed != nil {
			if _, ok := allowed[k]; !ok {
				continue
			}
		}
		if isSensitiveKey(k) {
			filtered[k] = "[REDACTED]"
			continue
		}
		filtered[k] = redactValue(v)
	}

	encoded, err := json.Marshal(filtered)
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return encoded
}

// SanitizeJSONObject recursively redacts sensitive keys and credential patterns inside a JSON object.
func SanitizeJSONObject(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(`{}`)
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return json.RawMessage(`{}`)
	}
	encoded, err := json.Marshal(redactValue(obj))
	if err != nil {
		return json.RawMessage(`{}`)
	}
	return encoded
}

// SanitizePendingWrites recursively redacts sensitive keys and credential patterns inside a JSON array.
func SanitizePendingWrites(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(`[]`)
	}
	var arr []any
	if err := json.Unmarshal(raw, &arr); err != nil || arr == nil {
		return json.RawMessage(`[]`)
	}
	encoded, err := json.Marshal(redactValue(arr))
	if err != nil {
		return json.RawMessage(`[]`)
	}
	return encoded
}

// SanitizeErrorMessage strips inline credentials (Bearer tokens, sk-* keys, key=secret pairs)
// from error strings before persisting to runs.error_message or events.payload.
func SanitizeErrorMessage(msg string) string {
	if msg == "" {
		return ""
	}
	out := bearerPattern.ReplaceAllString(msg, "Bearer [REDACTED]")
	out = skPattern.ReplaceAllString(out, "[REDACTED_KEY]")
	out = kvSecretPattern.ReplaceAllString(out, "$1=[REDACTED]")
	return out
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
			if isSensitiveKey(k) {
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
	default:
		return v
	}
}

func isSensitiveKey(key string) bool {
	lower := strings.ToLower(key)
	if _, safe := safeTokenKeyList[lower]; safe {
		return false
	}
	for _, frag := range sensitiveKeyFragments {
		if strings.Contains(lower, frag) {
			return true
		}
	}
	return false
}
