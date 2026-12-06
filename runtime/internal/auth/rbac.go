// Package auth implements tenant isolation and role-based access control (RBAC)
// for the control plane HTTP API per ADR-0008.
package auth

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/wmx-us/ai-infrastructure-platform/runtime/internal/domain"
)

// Action enumerates protected control-plane operations.
type Action string

const (
	ActionViewRun         Action = "view_run"
	ActionViewCheckpoints Action = "view_checkpoints"
	ActionForkRun         Action = "fork_run"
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
	},
	domain.RoleEvalExporter: {
		ActionViewRun:    true,
		ActionExportEval: true,
	},
	domain.RoleAdmin: {
		ActionViewRun:         true,
		ActionViewCheckpoints: true,
		ActionForkRun:         true,
		ActionExportEval:      true,
		ActionReconcile:       true,
	},
}

// ParsePrincipal extracts tenant, role, and subject headers from an HTTP request.
// Requires X-Tenant-ID and X-Role to be valid non-empty values.
func ParsePrincipal(r *http.Request) (domain.Principal, error) {
	tenant := strings.TrimSpace(r.Header.Get("X-Tenant-ID"))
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
	subj := strings.TrimSpace(r.Header.Get("X-Subject"))
	if subj == "" {
		subj = "anonymous"
	}
	return domain.Principal{
		TenantID: tenant,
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
