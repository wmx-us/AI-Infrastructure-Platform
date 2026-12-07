// Package auth implements tenant isolation, trusted HMAC bearer authentication,
// field-level payload projection, and RBAC for the control plane HTTP API (ADR-0008, ADR-0010).
package auth

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
)

// AuthMode selects how incoming HTTP caller identity is authenticated.
type AuthMode string

const (
	// AuthModeDevHeaders trusts X-Tenant-ID / X-Role headers (strictly for local dev/testing).
	AuthModeDevHeaders AuthMode = "dev_headers"
	// AuthModeHMACBearer requires a signed Authorization: Bearer <payload>.<sig> token.
	AuthModeHMACBearer AuthMode = "hmac_bearer"
)

// Config configures HTTP control-plane authentication.
type Config struct {
	Mode       AuthMode
	HMACSecret []byte
	Now        func() time.Time
}

// Action enumerates protected control-plane operations.
type Action string

const (
	ActionViewRun         Action = "view_run"
	ActionViewCheckpoints Action = "view_checkpoints"
	ActionForkRun         Action = "fork_run"
	ActionApproveRun      Action = "approve_run"
	ActionExportEval      Action = "export_eval"
	ActionReconcile       Action = "reconcile"
)

var rolePermissions = map[domain.Role]map[Action]bool{
	domain.RoleViewer: {
		ActionViewRun: true,
	},
	domain.RoleOperator: {
		ActionViewRun:         true,
		ActionViewCheckpoints: true,
		ActionForkRun:         true,
		ActionApproveRun:      true,
	},
	domain.RoleEvalExporter: {
		ActionViewRun:    true,
		ActionExportEval: true,
	},
	domain.RoleAdmin: {
		ActionViewRun:         true,
		ActionViewCheckpoints: true,
		ActionForkRun:         true,
		ActionApproveRun:      true,
		ActionExportEval:      true,
		ActionReconcile:       true,
	},
}

type tokenClaims struct {
	TenantID string `json:"tenant_id"`
	Role     string `json:"role"`
	Subject  string `json:"subject"`
	Exp      int64  `json:"exp"`
}

// SignBearerToken creates a signed HMAC-SHA256 bearer token for shared/non-dev deployments.
func SignBearerToken(p domain.Principal, secret []byte, ttl time.Duration, now time.Time) (string, error) {
	if len(secret) == 0 {
		return "", fmt.Errorf("empty HMAC secret")
	}
	if _, ok := rolePermissions[p.Role]; !ok {
		return "", fmt.Errorf("unsupported role %q", p.Role)
	}
	claims := tokenClaims{
		TenantID: p.TenantID,
		Role:     string(p.Role),
		Subject:  p.Subject,
		Exp:      now.Add(ttl).Unix(),
	}
	rawClaims, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(rawClaims)
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(payloadB64))
	sigB64 := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return payloadB64 + "." + sigB64, nil
}

// ParseAuthMode parses and validates an explicit authentication mode string.
// Empty or unrecognized values are rejected loudly.
func ParseAuthMode(raw string) (AuthMode, error) {
	switch AuthMode(strings.TrimSpace(raw)) {
	case AuthModeDevHeaders:
		return AuthModeDevHeaders, nil
	case AuthModeHMACBearer:
		return AuthModeHMACBearer, nil
	default:
		return "", fmt.Errorf("invalid auth mode %q: expected %q or %q", raw, AuthModeDevHeaders, AuthModeHMACBearer)
	}
}

// ValidateConfig verifies that authentication config has a valid mode and required credentials.
func ValidateConfig(cfg Config) error {
	mode, err := ParseAuthMode(string(cfg.Mode))
	if err != nil {
		return err
	}
	if mode == AuthModeHMACBearer && len(cfg.HMACSecret) == 0 {
		return fmt.Errorf("hmac_bearer mode requires non-empty HMAC secret")
	}
	return nil
}

// ParsePrincipal extracts caller identity using dev_headers mode (for unit tests/local dev).
func ParsePrincipal(r *http.Request) (domain.Principal, error) {
	return ParsePrincipalWithConfig(r, Config{Mode: AuthModeDevHeaders})
}

// ParsePrincipalWithConfig authenticates the caller according to cfg.Mode.
func ParsePrincipalWithConfig(r *http.Request, cfg Config) (domain.Principal, error) {
	switch cfg.Mode {
	case AuthModeDevHeaders:
		return parseDevHeaders(r)
	case AuthModeHMACBearer:
		return parseHMACBearer(r, cfg.HMACSecret, cfg.Now)
	default:
		return domain.Principal{}, fmt.Errorf("unsupported auth mode %q", cfg.Mode)
	}
}

func decodeHeaderValue(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "b64utf8:") {
		encoded := strings.TrimPrefix(trimmed, "b64utf8:")
		if dec, err := base64.RawURLEncoding.DecodeString(encoded); err == nil {
			return strings.TrimSpace(string(dec))
		}
	}
	return trimmed
}

func parseDevHeaders(r *http.Request) (domain.Principal, error) {
	tenant := decodeHeaderValue(r.Header.Get("X-Tenant-ID"))
	if tenant == "" {
		return domain.Principal{}, fmt.Errorf("missing X-Tenant-ID header")
	}
	roleStr := strings.TrimSpace(r.Header.Get("X-Role"))
	if roleStr == "" {
		return domain.Principal{}, fmt.Errorf("missing X-Role header")
	}
	role := domain.Role(roleStr)
	if _, ok := rolePermissions[role]; !ok {
		return domain.Principal{}, fmt.Errorf("unsupported role %q", roleStr)
	}
	subj := decodeHeaderValue(r.Header.Get("X-Subject"))
	if subj == "" {
		subj = "anonymous"
	}
	return domain.Principal{
		TenantID: tenant,
		Role:     role,
		Subject:  subj,
	}, nil
}

func parseHMACBearer(r *http.Request, secret []byte, nowFn func() time.Time) (domain.Principal, error) {
	if len(secret) == 0 {
		return domain.Principal{}, fmt.Errorf("server HMAC secret is not configured")
	}
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authz, "Bearer ") {
		return domain.Principal{}, fmt.Errorf("missing Bearer token")
	}
	token := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return domain.Principal{}, fmt.Errorf("malformed bearer token")
	}
	payloadB64, sigB64 := parts[0], parts[1]
	gotSig, err := base64.RawURLEncoding.DecodeString(sigB64)
	if err != nil {
		return domain.Principal{}, fmt.Errorf("invalid token signature encoding")
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(payloadB64))
	expectedSig := mac.Sum(nil)
	if !hmac.Equal(gotSig, expectedSig) {
		return domain.Principal{}, fmt.Errorf("invalid bearer token signature")
	}

	rawClaims, err := base64.RawURLEncoding.DecodeString(payloadB64)
	if err != nil {
		return domain.Principal{}, fmt.Errorf("invalid token claims encoding")
	}
	var claims tokenClaims
	if err := json.Unmarshal(rawClaims, &claims); err != nil {
		return domain.Principal{}, fmt.Errorf("invalid token claims JSON")
	}
	now := time.Now()
	if nowFn != nil {
		now = nowFn()
	}
	if claims.Exp <= now.Unix() {
		return domain.Principal{}, fmt.Errorf("bearer token expired")
	}
	if claims.TenantID == "" {
		return domain.Principal{}, fmt.Errorf("token missing tenant_id")
	}
	role := domain.Role(claims.Role)
	if _, ok := rolePermissions[role]; !ok {
		return domain.Principal{}, fmt.Errorf("unsupported role %q", claims.Role)
	}
	subj := claims.Subject
	if subj == "" {
		subj = "token-subject"
	}
	return domain.Principal{
		TenantID: claims.TenantID,
		Role:     role,
		Subject:  subj,
	}, nil
}

// Authorize checks both role permission for the action and optional tenant ownership of targetTenantID.
// Cross-tenant access returns domain.ErrNotFound so existence is not leaked across tenants.
func Authorize(p domain.Principal, action Action, targetTenantID string) error {
	if targetTenantID != "" && p.TenantID != targetTenantID {
		return domain.ErrNotFound
	}
	perms, ok := rolePermissions[p.Role]
	if !ok || !perms[action] {
		return fmt.Errorf("%w: role %q cannot perform %q", domain.ErrForbidden, p.Role, action)
	}
	return nil
}

// ProjectRunForRole redacts checkpoint-derived and sensitive payload fields from Run
// responses when the caller lacks ActionViewCheckpoints permission (ADR-0010).
func ProjectRunForRole(run domain.Run, p domain.Principal) domain.Run {
	if Authorize(p, ActionViewCheckpoints, run.TenantID) == nil {
		return run
	}
	run.InputPayload = nil
	run.OutputPayload = nil
	run.ForkOverrides = nil
	return run
}

// ProjectEventsForRole scrubs checkpoint-derived tool payloads AND LLM output content
// on detail reads when the caller lacks ActionViewCheckpoints.
func ProjectEventsForRole(events []domain.Event, p domain.Principal, tenantID string) []domain.Event {
	if Authorize(p, ActionViewCheckpoints, tenantID) == nil {
		return events
	}
	out := make([]domain.Event, len(events))
	for i, ev := range events {
		out[i] = ev
		switch ev.EventType {
		case domain.EventToolCallStarted, domain.EventToolCallCompleted:
			out[i].Payload = json.RawMessage(`{"_redacted":"requires checkpoint view permission"}`)
		case domain.EventLLMCallCompleted:
			if len(ev.Payload) == 0 {
				continue
			}
			var obj map[string]any
			dec := json.NewDecoder(bytes.NewReader(ev.Payload))
			dec.UseNumber()
			if err := dec.Decode(&obj); err == nil && obj != nil {
				if _, ok := obj["content"]; ok {
					delete(obj, "content")
					if b, mErr := json.Marshal(obj); mErr == nil {
						out[i].Payload = b
					}
				}
			}
		}
	}
	return out
}

// ProjectRunForEvalExport strips snapshot-derived input_payload and fork_overrides when
// the caller lacks ActionViewCheckpoints, keeping eval-relevant outputs sanitized (ADR-0011, ADR-0012).
func ProjectRunForEvalExport(run domain.Run, p domain.Principal) domain.Run {
	if Authorize(p, ActionViewCheckpoints, run.TenantID) == nil {
		return run
	}
	run.InputPayload = nil
	run.ForkOverrides = nil
	run.ErrorMessage = domain.SanitizeErrorMessage(run.ErrorMessage)
	if len(run.OutputPayload) > 0 {
		if sanitized, err := domain.SanitizeJSONObject(run.OutputPayload); err == nil {
			run.OutputPayload = sanitized
		}
	}
	return run
}

// ProjectEventsForEvalExport scrubs snapshot-derived args from tool_call_started,
// trims tool_call_completed receipts to safe eval keys, and scrubs content dumps
// when exporting to roles without checkpoint-view permissions.
func ProjectEventsForEvalExport(events []domain.Event, p domain.Principal, tenantID string) []domain.Event {
	if Authorize(p, ActionViewCheckpoints, tenantID) == nil {
		return events
	}
	safeReceiptKeys := []string{"tool", "ticket_id", "order_id", "idempotency_key", "executed_at"}
	out := make([]domain.Event, len(events))
	for i, ev := range events {
		out[i] = ev
		if len(ev.Payload) == 0 {
			continue
		}
		var obj map[string]any
		dec := json.NewDecoder(bytes.NewReader(ev.Payload))
		dec.UseNumber()
		if err := dec.Decode(&obj); err != nil {
			continue
		}
		changed := false
		switch ev.EventType {
		case domain.EventToolCallStarted:
			if _, hasArgs := obj["args"]; hasArgs {
				obj["args"] = "[REDACTED_FOR_EXPORT]"
				changed = true
			}
		case domain.EventToolCallCompleted:
			if rec, ok := obj["receipt"].(map[string]any); ok {
				filteredRec := make(map[string]any)
				for _, k := range safeReceiptKeys {
					if v, exists := rec[k]; exists {
						filteredRec[k] = v
					}
				}
				obj["receipt"] = filteredRec
				changed = true
			}
		case domain.EventLLMCallCompleted:
			if _, hasContent := obj["content"]; hasContent {
				delete(obj, "content")
				changed = true
			}
		}
		if changed {
			if b, mErr := json.Marshal(obj); mErr == nil {
				out[i].Payload = b
			}
		}
	}
	return out
}

// ProjectSpansForEvalExport filters Span attributes and error messages for non-checkpoint roles.
func ProjectSpansForEvalExport(spans []domain.Span, p domain.Principal, tenantID string) []domain.Span {
	if Authorize(p, ActionViewCheckpoints, tenantID) == nil {
		return spans
	}
	safeAttrKeys := []string{"cost_status", "attempts", "execution_mode", "waiting_approval"}
	out := make([]domain.Span, len(spans))
	for i, sp := range spans {
		out[i] = sp
		out[i].ErrorMessage = domain.SanitizeErrorMessage(sp.ErrorMessage)
		if len(sp.Attributes) > 0 {
			var attrs map[string]any
			dec := json.NewDecoder(bytes.NewReader(sp.Attributes))
			dec.UseNumber()
			if err := dec.Decode(&attrs); err == nil {
				filtered := make(map[string]any)
				for _, k := range safeAttrKeys {
					if v, ok := attrs[k]; ok {
						filtered[k] = v
					}
				}
				if b, mErr := json.Marshal(filtered); mErr == nil {
					out[i].Attributes = b
				}
			}
		}
	}
	return out
}
