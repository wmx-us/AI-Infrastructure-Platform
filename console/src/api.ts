import type {
  AuthContext,
  EvalReportRecord,
  ForkPreviewResult,
  ForkSideEffectMode,
  Run,
  RunDetailResponse,
  RunDiffResult,
} from './types.ts';
import { parseJsonLossless, serializeWithRawJsonField } from './jsonPrecision.ts';

const API_BASE = (import.meta as { env?: { VITE_API_BASE?: string } }).env?.VITE_API_BASE ?? '';

function encodeAsciiHeaderValue(value: string): string {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) > 0xff) {
      const bytes = new TextEncoder().encode(value);
      let bin = '';
      for (let j = 0; j < bytes.length; j++) {
        bin += String.fromCharCode(bytes[j]);
      }
      const b64 = btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/g, '');
      return `b64utf8:${b64}`;
    }
  }
  return value;
}

async function request<T>(path: string, auth: AuthContext, init?: RequestInit): Promise<T> {
  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
  };
  if (auth.bearerToken && auth.bearerToken.trim()) {
    headers['Authorization'] = `Bearer ${auth.bearerToken.trim()}`;
  } else {
    headers['X-Tenant-ID'] = encodeAsciiHeaderValue(auth.tenantId);
    headers['X-Role'] = auth.role;
    headers['X-Subject'] = encodeAsciiHeaderValue(auth.subject);
  }
  const res = await fetch(`${API_BASE}${path}`, {
    ...init,
    headers: {
      ...headers,
      ...(init?.headers ?? {}),
    },
  });

  const rawText = await res.text();
  let data: unknown = {};
  if (rawText.trim()) {
    try {
      data = parseJsonLossless<unknown>(rawText);
    } catch {
      data = {};
    }
  }
  if (!res.ok) {
    const errObj = data as { error?: unknown } | null;
    const msg = typeof errObj?.error === 'string' ? errObj.error : `HTTP ${res.status}`;
    throw new Error(msg);
  }
  return data as T;
}

export async function listRuns(auth: AuthContext, traceId?: string): Promise<Run[]> {
  const qs = traceId && traceId.trim() ? `?limit=50&trace_id=${encodeURIComponent(traceId.trim())}` : '?limit=50';
  const data = await request<{ runs: Run[] | null }>(`/v1/runs${qs}`, auth);
  return data.runs ?? [];
}

export async function createDemoRun(
  auth: AuthContext,
  payload: { modelId: string; promptVersion: string; inputJson: string }
): Promise<Run> {
  const rawBody = serializeWithRawJsonField(
    {
      task_type: 'demo_echo',
      model_id: payload.modelId,
      prompt_version: payload.promptVersion,
      pricing_version: '2026-12',
    },
    'input_payload',
    payload.inputJson
  );
  const data = await request<{ run: Run }>('/v1/runs', auth, {
    method: 'POST',
    body: rawBody,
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
    idempotencyKey?: string;
  }
): Promise<Run> {
  const overridesRaw = body.overridesJson.trim() || '{}';
  const rawBody = serializeWithRawJsonField(
    {
      checkpoint_id: body.checkpointId,
      fork_side_effect_mode: body.forkSideEffectMode,
      model_id: body.modelId,
      prompt_version: body.promptVersion,
      pricing_version: '2026-12',
      ...(body.idempotencyKey ? { idempotency_key: body.idempotencyKey } : {}),
    },
    'input_overrides',
    overridesRaw
  );
  const data = await request<{ run: Run }>(`/v1/runs/${encodeURIComponent(runId)}/fork`, auth, {
    method: 'POST',
    body: rawBody,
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
