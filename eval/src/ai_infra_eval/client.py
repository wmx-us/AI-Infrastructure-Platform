import json
import urllib.request
from typing import Any


class ControlPlaneClient:
    """Client for RBAC-protected eval export, diff, and report publishing endpoints."""

    def __init__(
        self,
        base_url: str,
        tenant_id: str,
        role: str = "eval_exporter",
        subject: str = "eval-runner",
        bearer_token: str = "",
    ):
        self.base_url = base_url.rstrip("/")
        self.tenant_id = tenant_id
        self.role = role
        self.subject = subject
        self.bearer_token = bearer_token

    def _request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        data = json.dumps(body).encode("utf-8") if body is not None else None
        headers = {
            "Content-Type": "application/json",
            "X-Tenant-ID": self.tenant_id,
            "X-Role": self.role,
            "X-Subject": self.subject,
        }
        if self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"
        req = urllib.request.Request(
            f"{self.base_url}{path}",
            data=data,
            headers=headers,
            method=method,
        )
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def export_run(self, run_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/runs/{run_id}/eval-export")

    def diff_runs(self, base_run_id: str, compare_run_id: str) -> dict[str, Any]:
        return self._request("GET", f"/v1/runs/{base_run_id}/diff?compare_to={compare_run_id}")

    def publish_report(self, report_payload: dict[str, Any]) -> dict[str, Any]:
        return self._request("POST", "/v1/eval-reports", report_payload)
