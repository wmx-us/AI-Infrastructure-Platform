import { useEffect, useMemo, useRef, useState } from 'react';
import { createDemoRun, diffRuns, forkRun, getForkPreview, getRunDetail, listEvalReports, listRuns } from './api';
import { stringifyJsonLossless } from './jsonPrecision';
import { buildSpanTreeRows } from './spanTree';
import type {
  AuthContext,
  CheckpointRecord,
  EvalReportRecord,
  ForkPreviewResult,
  ForkSideEffectMode,
  Role,
  Run,
  RunDetailResponse,
  RunDiffResult,
} from './types';

function makeIdempotencyKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return `fork-${crypto.randomUUID()}`;
  }
  return `fork-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

function decodeBearerClaims(token: string): { tenant_id?: string; role?: Role } | null {
  try {
    const parts = token.trim().split('.');
    if (parts.length !== 2) return null;
    const b64 = parts[0].replace(/-/g, '+').replace(/_/g, '/');
    const pad = b64 + '='.repeat((4 - (b64.length % 4)) % 4);
    const bin = atob(pad);
    const bytes = Uint8Array.from(bin, (c) => c.charCodeAt(0));
    const decoded = new TextDecoder('utf-8').decode(bytes);
    const parsed = JSON.parse(decoded) as { tenant_id?: string; role?: Role };
    return parsed;
  } catch {
    return null;
  }
}

export default function App() {
  const [auth, setAuth] = useState<AuthContext>({
    tenantId: 'default-tenant',
    role: 'operator',
    subject: 'console-dev',
    bearerToken: '',
  });
  const [runs, setRuns] = useState<Run[]>([]);
  const [selectedId, setSelectedId] = useState<string>('');
  const [traceFilter, setTraceFilter] = useState<string>('');
  const [refreshSeq, setRefreshSeq] = useState<number>(0);
  const [detail, setDetail] = useState<RunDetailResponse | null>(null);
  const [activeTab, setActiveTab] = useState<'timeline' | 'events' | 'checkpoints' | 'diff' | 'eval'>('timeline');
  const [errorMsg, setErrorMsg] = useState<string>('');
  const [evalReports, setEvalReports] = useState<EvalReportRecord[]>([]);

  // Fork modal state
  const [forkTargetCkpt, setForkTargetCkpt] = useState<CheckpointRecord | null>(null);
  const [forkPreview, setForkPreview] = useState<ForkPreviewResult | null>(null);
  const [forkPreviewLoading, setForkPreviewLoading] = useState(false);
  const [forkPreviewError, setForkPreviewError] = useState('');
  const [forkSubmitting, setForkSubmitting] = useState(false);
  const [forkIdempotencyKey, setForkIdempotencyKey] = useState('');
  const [forkMode, setForkMode] = useState<ForkSideEffectMode>('new_operation');
  const [forkModel, setForkModel] = useState('gpt-4.1');
  const [forkPromptVer, setForkPromptVer] = useState('v2');
  const [forkOverrides, setForkOverrides] = useState('{"prompt":"refined prompt"}');

  // Diff state
  const [compareRunId, setCompareRunId] = useState<string>('');
  const [diffResult, setDiffResult] = useState<RunDiffResult | null>(null);
  const runsReqSeqRef = useRef(0);
  const diffReqSeqRef = useRef(0);
  const forkPreviewReqSeqRef = useRef(0);
  const forkModalActiveRef = useRef(false);
  const selectedIdRef = useRef(selectedId);
  const compareRunIdRef = useRef(compareRunId);
  selectedIdRef.current = selectedId;
  compareRunIdRef.current = compareRunId;

  function selectRunId(nextId: string) {
    selectedIdRef.current = nextId;
    setSelectedId(nextId);
  }

  function closeForkModal() {
    forkPreviewReqSeqRef.current++;
    forkModalActiveRef.current = false;
    setForkTargetCkpt(null);
    setForkPreview(null);
    setForkPreviewError('');
    setForkPreviewLoading(false);
  }

  const canFork = auth.role === 'operator' || auth.role === 'admin';
  const canViewCheckpoints = auth.role === 'operator' || auth.role === 'admin';

  async function refreshRuns(preferredId?: string, preferredCompareId?: string, traceOverride?: string) {
    const reqSeq = ++runsReqSeqRef.current;
    try {
      setErrorMsg('');
      const activeTrace = traceOverride !== undefined ? traceOverride : traceFilter;
      const [list, reports] = await Promise.all([listRuns(auth, activeTrace), listEvalReports(auth).catch(() => [])]);
      if (reqSeq !== runsReqSeqRef.current) return;
      setRuns(list);
      setEvalReports(reports);
      const currentSelected = selectedIdRef.current;
      const nextId = preferredId ?? (list.some((r) => r.ID === currentSelected) ? currentSelected : list[0]?.ID ?? '');
      selectedIdRef.current = nextId;
      setSelectedId(nextId);
      setCompareRunId((prev) => {
        const candidate = preferredCompareId ?? prev;
        if (candidate && candidate !== nextId && list.some((r) => r.ID === candidate)) {
          return candidate;
        }
        return list.find((r) => r.ID !== nextId)?.ID ?? '';
      });
      setRefreshSeq((n) => n + 1);
    } catch (err) {
      if (reqSeq !== runsReqSeqRef.current) return;
      setRuns([]);
      setDetail(null);
      diffReqSeqRef.current++;
      setDiffResult(null);
      setErrorMsg(err instanceof Error ? err.message : String(err));
    }
  }

  useEffect(() => {
    void refreshRuns();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [auth.tenantId, auth.role, auth.bearerToken]);

  useEffect(() => {
    diffReqSeqRef.current++;
    setDiffResult(null);
    if (!selectedId) {
      setDetail(null);
      return;
    }
    let cancelled = false;
    getRunDetail(auth, selectedId)
      .then((res) => {
        if (!cancelled) {
          setDetail(res);
          setErrorMsg('');
        }
      })
      .catch((err) => {
        if (!cancelled) {
          setDetail(null);
          setDiffResult(null);
          setErrorMsg(err instanceof Error ? err.message : String(err));
        }
      });
    return () => {
      cancelled = true;
    };
  }, [auth, selectedId, refreshSeq]);

  useEffect(() => {
    if (!selectedId) return;
    setCompareRunId((prev) => {
      if (prev && prev !== selectedId && runs.some((r) => r.ID === prev)) {
        return prev;
      }
      return runs.find((r) => r.ID !== selectedId)?.ID ?? '';
    });
  }, [selectedId, runs]);

  const spanTreeRows = useMemo(() => buildSpanTreeRows(detail?.spans ?? []), [detail]);

  const maxSpanDuration = useMemo(() => {
    const spans = detail?.spans ?? [];
    return spans.reduce((m, s) => Math.max(m, s.DurationMs), 1);
  }, [detail]);

  const canSubmitFork = Boolean(
    detail &&
      forkTargetCkpt &&
      forkPreview &&
      !forkPreviewLoading &&
      !forkPreviewError &&
      !forkSubmitting &&
      forkPreview.parent_run_id === detail.run.ID &&
      forkPreview.checkpoint_id === forkTargetCkpt.ID
  );

  async function handleCreateDemo() {
    try {
      setErrorMsg('');
      const created = await createDemoRun(auth, {
        modelId: 'gpt-4.1-mini',
        promptVersion: 'v1',
        inputJson: '{"task":"demo","order_id":9007199254740993}',
      });
      await refreshRuns(created.ID);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    }
  }

  async function openForkModal(ckpt: CheckpointRecord) {
    if (!detail) return;
    const reqSeq = ++forkPreviewReqSeqRef.current;
    forkModalActiveRef.current = true;
    const runId = detail.run.ID;
    setForkTargetCkpt(ckpt);
    setForkPreview(null);
    setForkPreviewError('');
    setForkPreviewLoading(true);
    setForkSubmitting(false);
    setForkIdempotencyKey(makeIdempotencyKey());
    setForkModel(detail.run.ModelID || 'gpt-4.1');
    setForkPromptVer(detail.run.PromptVersion ? `${detail.run.PromptVersion}-fork` : 'v2');
    try {
      const preview = await getForkPreview(auth, runId, ckpt.ID);
      if (reqSeq !== forkPreviewReqSeqRef.current || !forkModalActiveRef.current) return;
      setForkPreview(preview);
    } catch (err) {
      if (reqSeq !== forkPreviewReqSeqRef.current || !forkModalActiveRef.current) return;
      const msg = err instanceof Error ? err.message : String(err);
      setForkPreviewError(msg);
      setErrorMsg(msg);
    } finally {
      if (reqSeq === forkPreviewReqSeqRef.current && forkModalActiveRef.current) {
        setForkPreviewLoading(false);
      }
    }
  }

  async function submitFork() {
    if (!detail || !forkTargetCkpt || !canSubmitFork) return;
    const parentId = detail.run.ID;
    try {
      setForkSubmitting(true);
      setErrorMsg('');
      const forked = await forkRun(auth, parentId, {
        checkpointId: forkTargetCkpt.ID,
        forkSideEffectMode: forkMode,
        modelId: forkModel,
        promptVersion: forkPromptVer,
        overridesJson: forkOverrides,
        idempotencyKey: forkIdempotencyKey,
      });
      closeForkModal();
      setDiffResult(null);
      setTraceFilter('');
      await refreshRuns(parentId, forked.ID, '');
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : String(err));
    } finally {
      setForkSubmitting(false);
    }
  }

  async function runDiff() {
    if (!selectedId || !compareRunId || compareRunId === selectedId) return;
    const reqSeq = ++diffReqSeqRef.current;
    const reqBase = selectedId;
    const reqCmp = compareRunId;
    try {
      setErrorMsg('');
      const res = await diffRuns(auth, reqBase, reqCmp);
      if (
        reqSeq !== diffReqSeqRef.current ||
        selectedIdRef.current !== reqBase ||
        compareRunIdRef.current !== reqCmp
      ) {
        return;
      }
      setDiffResult(res);
    } catch (err) {
      if (reqSeq !== diffReqSeqRef.current) return;
      setErrorMsg(err instanceof Error ? err.message : String(err));
    }
  }

  return (
    <div>
      <header className="topbar">
        <h1>AI Infra Console — OTel Observability & Time-Travel</h1>
        <div className="controls">
          <label className="muted">
            Tenant:{' '}
            <input
              value={auth.tenantId}
              disabled={Boolean(decodeBearerClaims(auth.bearerToken ?? '')?.tenant_id)}
              onChange={(e) => setAuth((a) => ({ ...a, tenantId: e.target.value }))}
              style={{ width: 120 }}
            />
          </label>
          <label className="muted">
            Role:{' '}
            <select
              value={auth.role}
              disabled={Boolean(decodeBearerClaims(auth.bearerToken ?? '')?.role)}
              onChange={(e) => setAuth((a) => ({ ...a, role: e.target.value as Role }))}
            >
              <option value="viewer">viewer</option>
              <option value="operator">operator</option>
              <option value="eval_exporter">eval_exporter</option>
              <option value="admin">admin</option>
            </select>
          </label>
          <label className="muted">
            Bearer:{' '}
            <input
              type="password"
              placeholder="optional HMAC token"
              value={auth.bearerToken ?? ''}
              onChange={(e) => {
                const tok = e.target.value;
                const claims = decodeBearerClaims(tok);
                setAuth((a) => ({
                  ...a,
                  bearerToken: tok,
                  ...(claims?.tenant_id ? { tenantId: claims.tenant_id } : {}),
                  ...(claims?.role ? { role: claims.role } : {}),
                }));
              }}
              style={{ width: 130 }}
            />
          </label>
          <button className="secondary" onClick={() => void refreshRuns()}>
            Refresh
          </button>
          <button disabled={!canFork} onClick={() => void handleCreateDemo()}>
            + New Demo Run
          </button>
        </div>
      </header>

      <div className="layout">
        <aside className="sidebar">
          <div className="row" style={{ marginBottom: 8 }}>
            <strong>Runs ({runs.length})</strong>
            <span className="muted">{auth.tenantId}</span>
          </div>
          <div className="row" style={{ marginBottom: 8, gap: 4 }}>
            <input
              placeholder="Search TraceID..."
              value={traceFilter}
              onChange={(e) => setTraceFilter(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter') void refreshRuns();
              }}
              style={{ flex: 1, minWidth: 0 }}
            />
            <button className="secondary" onClick={() => void refreshRuns()}>
              Find
            </button>
          </div>
          {runs.map((r) => (
            <div
              key={r.ID}
              className={`run-item ${r.ID === selectedId ? 'active' : ''}`}
              onClick={() => selectRunId(r.ID)}
            >
              <div className="row">
                <span className="mono">{r.ID.slice(0, 8)}</span>
                <span className={`badge ${r.Status}`}>{r.Status}</span>
              </div>
              <div className="muted" style={{ marginTop: 4 }}>
                {r.TaskType} · {r.ModelID || 'default'} ({r.PromptVersion || '-'})
              </div>
              {r.ParentRunID && (
                <div className="muted" style={{ marginTop: 3 }}>
                  ↳ Fork of {r.ParentRunID.slice(0, 8)} ({r.ForkSideEffectMode})
                </div>
              )}
            </div>
          ))}
        </aside>

        <main className="main">
          {errorMsg && <div className="error-box">{errorMsg}</div>}

          {detail ? (
            <>
              <section className="card">
                <div className="row">
                  <div>
                    <strong className="mono">{detail.run.ID}</strong>{' '}
                    <span className={`badge ${detail.run.Status}`}>{detail.run.Status}</span>
                  </div>
                  <span className="muted mono">TraceID: {detail.run.TraceID}</span>
                </div>
                <div className="muted" style={{ marginTop: 6 }}>
                  Model: {detail.run.ModelID || '-'} | Prompt: {detail.run.PromptVersion || '-'} |
                  Pricing: {detail.run.PricingVersion || '-'} | FencingToken: {detail.run.FencingToken}
                  {detail.run.ForkSourceStepName ? ` | ForkStep: ${detail.run.ForkSourceStepName}` : ''}
                  {detail.run.InputPayload == null ? ' | Snapshots hidden for viewer' : ''}
                </div>
              </section>

              <div className="tabs">
                <button
                  className={activeTab === 'timeline' ? '' : 'secondary'}
                  onClick={() => setActiveTab('timeline')}
                >
                  OTel Timeline ({detail.spans?.length ?? 0})
                </button>
                <button
                  className={activeTab === 'events' ? '' : 'secondary'}
                  onClick={() => setActiveTab('events')}
                >
                  Event Log ({detail.events?.length ?? 0})
                </button>
                <button
                  className={activeTab === 'checkpoints' ? '' : 'secondary'}
                  onClick={() => setActiveTab('checkpoints')}
                >
                  Checkpoints & Fork ({detail.checkpoints?.length ?? 0})
                </button>
                <button
                  className={activeTab === 'diff' ? '' : 'secondary'}
                  onClick={() => setActiveTab('diff')}
                >
                  Version Diff
                </button>
                <button
                  className={activeTab === 'eval' ? '' : 'secondary'}
                  onClick={() => setActiveTab('eval')}
                >
                  Eval Reports ({evalReports.length})
                </button>
              </div>

              {activeTab === 'timeline' && (
                <section className="card">
                  <table>
                    <thead>
                      <tr>
                        <th>Span</th>
                        <th>Kind</th>
                        <th>Step</th>
                        <th>Tokens (in/out)</th>
                        <th>Cost (μ$)</th>
                        <th>Duration</th>
                      </tr>
                    </thead>
                    <tbody>
                      {spanTreeRows.map(({ span: sp, depth }) => (
                        <tr key={sp.ID || sp.SpanID}>
                          <td>
                            <div className="mono" style={{ paddingLeft: depth * 18 }}>
                              {depth > 0 ? '└─ ' : ''}
                              {sp.Name}
                            </div>
                            <div style={{ paddingLeft: depth * 18 }}>
                              <span className={`badge ${sp.Status}`}>{sp.Status}</span>{' '}
                              <span className="muted mono" style={{ fontSize: 11 }}>
                                span={sp.SpanID}
                                {sp.ParentSpanID ? ` parent=${sp.ParentSpanID}` : ' (root)'}
                              </span>
                            </div>
                          </td>
                          <td>{sp.SpanKind}</td>
                          <td className="mono">{sp.StepName || '-'}</td>
                          <td className="mono">
                            {sp.InputTokens} / {sp.OutputTokens}
                          </td>
                          <td className="mono">{sp.CostMicros}</td>
                          <td style={{ minWidth: 140 }}>
                            <div className="mono">{sp.DurationMs} ms</div>
                            <div className="span-bar-wrap">
                              <div
                                className="span-bar"
                                style={{ width: `${Math.max(4, (sp.DurationMs / maxSpanDuration) * 100)}%` }}
                              />
                            </div>
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </section>
              )}

              {activeTab === 'events' && (
                <section className="card">
                  <table>
                    <thead>
                      <tr>
                        <th>Seq</th>
                        <th>Event</th>
                        <th>Step</th>
                        <th>Worker / Token</th>
                        <th>Payload (Redacted)</th>
                      </tr>
                    </thead>
                    <tbody>
                      {(detail.events ?? []).map((ev) => (
                        <tr key={ev.Seq}>
                          <td className="mono">{ev.Seq}</td>
                          <td className="mono">{ev.EventType}</td>
                          <td className="mono">{ev.StepName || '-'}</td>
                          <td className="mono">
                            {ev.WorkerID || '-'} #{ev.FencingToken}
                          </td>
                          <td className="mono">{stringifyJsonLossless(ev.Payload)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </section>
              )}

              {activeTab === 'checkpoints' && (
                <section className="card">
                  {!canViewCheckpoints ? (
                    <div className="muted">
                      当前角色 <span className="mono">{auth.role}</span> 无权查看 Checkpoint 快照（仅{' '}
                      <span className="mono">operator</span> / <span className="mono">admin</span> 可访问）。
                    </div>
                  ) : (detail.checkpoints?.length ?? 0) === 0 ? (
                    <div className="muted">该 Run 暂无已落盘的 Checkpoint 快照（可能尚在排队或首步未提交）。</div>
                  ) : (
                    <table>
                      <thead>
                        <tr>
                          <th>Step (Pre-Step Boundary)</th>
                          <th>Covered Seq</th>
                          <th>Pre-Step Snapshot</th>
                          <th>Time-Travel</th>
                        </tr>
                      </thead>
                      <tbody>
                        {(detail.checkpoints ?? []).map((ck) => (
                          <tr key={ck.ID}>
                            <td className="mono">{ck.StepName}</td>
                            <td className="mono">{ck.CoveredEventSeq}</td>
                            <td className="mono">{stringifyJsonLossless(ck.StateSnapshot)}</td>
                            <td>
                              <button disabled={!canFork} onClick={() => void openForkModal(ck)}>
                                Fork From Here
                              </button>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  )}
                </section>
              )}

              {activeTab === 'diff' && (
                <section className="card">
                  <div className="controls" style={{ marginBottom: 12 }}>
                    <span className="muted">Base: {detail.run.ID.slice(0, 8)}</span>
                    <span>vs</span>
                    <select
                      value={compareRunId}
                      onChange={(e) => {
                        diffReqSeqRef.current++;
                        setCompareRunId(e.target.value);
                        setDiffResult(null);
                      }}
                    >
                      <option value="">-- Select Compare Run --</option>
                      {runs
                        .filter((r) => r.ID !== detail.run.ID)
                        .map((r) => (
                          <option key={r.ID} value={r.ID}>
                            {r.ID.slice(0, 8)} ({r.ModelID || '-'} / {r.PromptVersion || '-'})
                          </option>
                        ))}
                    </select>
                    <button disabled={!compareRunId || compareRunId === detail.run.ID} onClick={() => void runDiff()}>
                      Compute Aligned Diff
                    </button>
                  </div>

                  {diffResult && (
                    <div>
                      <div style={{ marginBottom: 8 }}>
                        Mode: <span className="badge">{diffResult.mode}</span>{' '}
                        {diffResult.shared_checkpoint_id && (
                          <span className="muted mono">
                            Shared Checkpoint: {diffResult.shared_checkpoint_id.slice(0, 8)}
                          </span>
                        )}
                        {diffResult.pricing_status && diffResult.pricing_status !== 'complete' && (
                          <div className="warning-box" style={{ marginTop: 8 }}>
                            ⚠ 定价不完整（<span className="mono">{diffResult.pricing_status}</span>）：部分 Span 缺失模型费率或用量，下方费用差额仅供结构对比参考。
                          </div>
                        )}
                      </div>
                      <table>
                        <thead>
                          <tr>
                            <th>Scope</th>
                            <th>Duration (ms)</th>
                            <th>Tokens (in / out)</th>
                            <th>Cost (μ$)</th>
                          </tr>
                        </thead>
                        <tbody>
                          <tr>
                            <td>Base Prefix (Reused)</td>
                            <td className="mono">{diffResult.base_prefix.duration_ms}</td>
                            <td className="mono">
                              {diffResult.base_prefix.input_tokens} / {diffResult.base_prefix.output_tokens}
                            </td>
                            <td className="mono">{diffResult.base_prefix.cost_micros}</td>
                          </tr>
                          <tr>
                            <td>Base Post-Fork ({diffResult.base.model_id} / {diffResult.base.prompt_version})</td>
                            <td className="mono">{diffResult.base_post_fork.duration_ms}</td>
                            <td className="mono">
                              {diffResult.base_post_fork.input_tokens} / {diffResult.base_post_fork.output_tokens}
                            </td>
                            <td className="mono">{diffResult.base_post_fork.cost_micros}</td>
                          </tr>
                          <tr>
                            <td>
                              Compare Post-Fork ({diffResult.compare.model_id} / {diffResult.compare.prompt_version})
                            </td>
                            <td className="mono">{diffResult.compare_post_fork.duration_ms}</td>
                            <td className="mono">
                              {diffResult.compare_post_fork.input_tokens} /{' '}
                              {diffResult.compare_post_fork.output_tokens}
                            </td>
                            <td className="mono">{diffResult.compare_post_fork.cost_micros}</td>
                          </tr>
                          <tr>
                            <td>
                              <strong>Post-Fork Delta (Compare - Base)</strong>
                            </td>
                            <td className="mono">{diffResult.delta_post_fork.duration_ms}</td>
                            <td className="mono">
                              {diffResult.delta_post_fork.input_tokens} / {diffResult.delta_post_fork.output_tokens}
                            </td>
                            <td className="mono">{diffResult.delta_post_fork.cost_micros}</td>
                          </tr>
                          <tr>
                            <td>
                              <strong>Effective Total (Prefix + Compare Post-Fork)</strong>
                            </td>
                            <td className="mono">{diffResult.effective_total.duration_ms}</td>
                            <td className="mono">
                              {diffResult.effective_total.input_tokens} / {diffResult.effective_total.output_tokens}
                            </td>
                            <td className="mono">{diffResult.effective_total.cost_micros}</td>
                          </tr>
                        </tbody>
                      </table>
                    </div>
                  )}
                </section>
              )}

              {activeTab === 'eval' && (
                <section className="card">
                  {evalReports.length === 0 ? (
                    <div className="muted">
                      暂无评测报告。运行 <span className="mono">eval/</span> Python 评测流水线并{' '}
                      <span className="mono">--publish-url</span> 上报后即可在此展示。
                    </div>
                  ) : (
                    <table>
                      <thead>
                        <tr>
                          <th>Dataset / Mode</th>
                          <th>Versions (Base → Compare)</th>
                          <th>Cases</th>
                          <th>Accuracy (Δ)</th>
                          <th>Cost Δ / Effective (μ$)</th>
                        </tr>
                      </thead>
                      <tbody>
                        {evalReports.map((rep) => (
                          <tr key={rep.ID}>
                            <td>
                              <div className="mono">{rep.DatasetVersion}</div>
                              <span className="badge">{rep.ComparisonMode}</span>
                            </td>
                            <td className="mono">
                              {rep.BaseModelID || rep.BaseLabel} ({rep.BasePromptVer || '-'}) →{' '}
                              {rep.CompareModelID || rep.CompareLabel} ({rep.ComparePromptVer || '-'})
                              <div className="muted">pricing: {rep.PricingVersion || '-'}</div>
                            </td>
                            <td className="mono">{rep.CaseCount}</td>
                            <td className="mono">
                              {(rep.BaseAccuracy * 100).toFixed(1)}% → {(rep.CompareAccuracy * 100).toFixed(1)}%
                              <div className="muted">
                                Δ {((rep.SummaryPayload?.delta_accuracy ?? rep.CompareAccuracy - rep.BaseAccuracy) * 100).toFixed(1)}%
                              </div>
                            </td>
                            <td className="mono">
                              Δ {rep.SummaryPayload?.delta_total_cost_micros ?? 0}
                              <div className="muted">
                                eff: {rep.SummaryPayload?.effective_total_cost_micros ?? 0}
                                {rep.SummaryPayload?.pricing_status && rep.SummaryPayload.pricing_status !== 'complete'
                                  ? ` (${rep.SummaryPayload.pricing_status})`
                                  : ''}
                              </div>
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  )}
                </section>
              )}
            </>
          ) : (
            <div className="card muted">Select a run or click &ldquo;+ New Demo Run&rdquo; to inspect execution.</div>
          )}
        </main>
      </div>

      {forkTargetCkpt && (
        <div className="modal-backdrop">
          <div className="modal">
            <h3 style={{ margin: 0 }}>
              Time-Travel Fork from <span className="mono">{forkTargetCkpt.StepName}</span>
            </h3>
            <div className="muted">
              将从该步执行前快照（seq={forkTargetCkpt.CoveredEventSeq}）恢复，并重新执行分叉点之后的步骤。
            </div>

            {forkPreviewLoading && (
              <div className="muted">正在加载副作用预览（Fork Preview）...</div>
            )}

            {forkPreviewError && (
              <div className="error-box">副作用预览失败：{forkPreviewError}</div>
            )}

            {forkPreview && (
              <div className="warning-box">
                <strong>副作用重放提示：</strong>
                {forkPreview.reexecuted_side_effect_steps.length === 0 ? (
                  forkPreview.parent_status && !['completed', 'failed', 'cancelled'].includes(forkPreview.parent_status) ? (
                    <div>父 Run 尚处于活动状态（{forkPreview.parent_status}），分叉仍可能触发后续步骤。</div>
                  ) : (
                    <div>该分叉点之后无外部副作用工具调用。</div>
                  )
                ) : (
                  <ul style={{ margin: '6px 0 0 18px', padding: 0 }}>
                    {forkPreview.reexecuted_side_effect_steps.map((s, idx) => (
                      <li key={`${s.seq}-${idx}`} className="mono">
                        {s.predicted ? '[predicted] ' : `seq=${s.seq} · `}
                        {s.step_name} · {s.tool_name} ({s.capability}) key={s.idempotency_key}
                      </li>
                    ))}
                  </ul>
                )}
              </div>
            )}

            <label>
              写工具幂等策略（fork_side_effect_mode）：
              <select
                value={forkMode}
                onChange={(e) => setForkMode(e.target.value as ForkSideEffectMode)}
                style={{ width: '100%', marginTop: 4 }}
              >
                <option value="new_operation">new_operation（基于新 Run 派生新幂等键，发起新操作）</option>
                <option value="continue_same_operation">
                  continue_same_operation（复用父 Run 原幂等键，继续同一业务操作）
                </option>
              </select>
            </label>

            <div className="row">
              <label style={{ flex: 1 }}>
                Model ID
                <input
                  value={forkModel}
                  onChange={(e) => setForkModel(e.target.value)}
                  style={{ width: '100%', marginTop: 4 }}
                />
              </label>
              <label style={{ flex: 1 }}>
                Prompt Version
                <input
                  value={forkPromptVer}
                  onChange={(e) => setForkPromptVer(e.target.value)}
                  style={{ width: '100%', marginTop: 4 }}
                />
              </label>
            </div>

            <label>
              Input Overrides (JSON)
              <textarea
                rows={4}
                value={forkOverrides}
                onChange={(e) => setForkOverrides(e.target.value)}
                className="mono"
                style={{ width: '100%', marginTop: 4 }}
              />
            </label>

            <div className="row" style={{ justifyContent: 'flex-end' }}>
              <button className="secondary" onClick={closeForkModal}>
                Cancel
              </button>
              <button disabled={!canSubmitFork} onClick={() => void submitFork()}>
                {forkSubmitting ? 'Launching Fork...' : 'Confirm & Launch Fork'}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
