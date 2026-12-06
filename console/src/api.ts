import type {
  AuthContext,
  EvalReportRecord,
  ForkPreviewResult,
  ForkSideEffectMode,
  Run,
  RunDetailResponse,
  RunDiffResult,
} from './types';

const API_BASE = import.meta.env.VITE_API_BASE ?? '';

async function request<T>(path: string, auth: AuthContext, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: {
      'Content-Type': 'application/json',
      'X-Tenant-ID': auth.tenantId,
      'X-Role': auth.role,
      'X-Subject': auth.subject,
      ...(init?.headers ?? {}),
    },
  });

  const data = await res.json().catch(() => ({}));
  if (!res.ok) {
    const msg = typeof data?.error === 'string' ? data.error : `HTTP ${res.status}`;
    throw new Error(msg);
  }
  return data as T;
}

export async function listRuns(auth: AuthContext): Promise<Run[]> {
  const data = await request<{ runs: Run[] | null }>('/v1/runs?limit=50', auth);
  return data.runs ?? [];
}

export async function createDemoRun(
  auth: AuthContext,
  payload: { modelId: string; promptVersion: string; inputJson: string }
): Promise<Run> {
  const parsedInput = JSON.parse(payload.inputJson) as Record<string, unknown>;
  const data = await request<{ run: Run }>('/v1/runs', auth, {
    method: 'POST',
    body: JSON.stringify({
      task_type: 'demo_echo',
      model_id: payload.modelId,
      prompt_version: payload.promptVersion,
      pricing_version: '2026-12',
      input_payload: parsedInput,
    }),
  });
  return data.run;
}

export function getRunDetail(auth: AuthContext, runId: string): Promise<RunDetailResponse> {
  return request<RunDetailResponse>(`/v1/runs/${encodeURIComponent(runId)}`, auth);
}

export function getForkPreview(
  auth: AuthContext,
  runId: string,
  checkpointId: string
): Promise<ForkPreviewResult> {
  return request<ForkPreviewResult>(
    `/v1/runs/${encodeURIComponent(runId)}/checkpoints/${encodeURIComponent(checkpointId)}/fork-preview`,
    auth
  );
}

export async function forkRun(
  auth: AuthContext,
  runId: string,
  body: {
    checkpointId: string;
    forkSideEffectMode: ForkSideEffectMode;
    modelId: string;
    promptVersion: string;
    overridesJson: string;
  }
): Promise<Run> {
  const overrides = body.overridesJson.trim() ? JSON.parse(body.overridesJson) : {};
  const data = await request<{ run: Run }>(`/v1/runs/${encodeURIComponent(runId)}/fork`, auth, {
    method: 'POST',
    body: JSON.stringify({
      checkpoint_id: body.checkpointId,
      fork_side_effect_mode: body.forkSideEffectMode,
      model_id: body.modelId,
      prompt_version: body.promptVersion,
      pricing_version: '2026-12',
      input_overrides: overrides,
    }),
  });
  return data.run;
}

export function diffRuns(
  auth: AuthContext,
  baseRunId: string,
  compareRunId: string
): Promise<RunDiffResult> {
  return request<RunDiffResult>(
    `/v1/runs/${encodeURIComponent(baseRunId)}/diff?compare_to=${encodeURIComponent(compareRunId)}`,
    auth
  );
}

export async function listEvalReports(auth: AuthContext): Promise<EvalReportRecord[]> {
  const data = await request<{ reports: EvalReportRecord[] | null }>('/v1/eval-reports', auth);
  return data.reports ?? [];
}
