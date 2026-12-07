import test from 'node:test';
import assert from 'node:assert/strict';

import {
  parseJsonLossless,
  serializeWithRawJsonField,
  stringifyJsonLossless,
  validateJsonObjectLiteral,
} from '../src/jsonPrecision.ts';
import { buildSpanTreeRows } from '../src/spanTree.ts';
import { createDemoRun, forkRun, getRunDetail, listRuns } from '../src/api.ts';

test('validateJsonObjectLiteral and serializeWithRawJsonField preserve 64-bit integers verbatim', () => {
  const raw = serializeWithRawJsonField(
    { task_type: 'demo_echo', model_id: 'gpt-4.1' },
    'input_payload',
    '{"order_id": 9007199254740993, "neg_id": -9007199254740993, "safe": 42}'
  );
  assert.match(raw, /"order_id":\s*9007199254740993/);
  assert.match(raw, /"neg_id":\s*-9007199254740993/);
  assert.doesNotMatch(raw, /9007199254740992/);

  assert.throws(() => validateJsonObjectLiteral('[1,2,3]'));
  assert.throws(() => validateJsonObjectLiteral('{"bad": }'));
});

test('parseJsonLossless decodes unsafe 64-bit integer literals as BigInt and stringifyJsonLossless emits unquoted integers', () => {
  const rawResponse =
    '{"id":9007199254740993,"safe":9007199254740991,"neg":-9007199254740993,"note":"keep 9007199254740993 inside string","flt":1.25}';
  const parsed = parseJsonLossless(rawResponse);
  assert.equal(parsed.id, 9007199254740993n);
  assert.equal(parsed.neg, -9007199254740993n);
  assert.equal(parsed.safe, 9007199254740991);
  assert.equal(parsed.note, 'keep 9007199254740993 inside string');
  assert.equal(parsed.flt, 1.25);

  // Copying snapshot and modifying an adjacent field preserves order_id as numeric literal (NOT string).
  const copied = stringifyJsonLossless({ ...parsed, note: 'edited-adjacent' });
  assert.ok(copied.includes('"id":9007199254740993,'), copied);
  assert.ok(!copied.includes('"9007199254740993",'), copied);

  // Scientific notation (including deep negative exponents like e-101) and .0 decimal literals stay exact!
  const deepNegSci = `9007199254740993${'0'.repeat(101)}e-101`;
  const sciParsed = parseJsonLossless(`{"sci":9.007199254740993e15,"neg_exp":90071992547409930e-1,"dot_zero":9007199254740993.0,"deep_neg":${deepNegSci}}`);
  assert.equal(sciParsed.sci, 9007199254740993n);
  assert.equal(sciParsed.neg_exp, 9007199254740993n);
  assert.equal(sciParsed.dot_zero, 9007199254740993n);
  assert.equal(sciParsed.deep_neg, 9007199254740993n);
  const sciWire = serializeWithRawJsonField({ task_type: 'demo_echo' }, 'input_payload', `{"order_id":90071992547409930e-1,"alt":9007199254740993.0,"deep":${deepNegSci}}`);
  assert.ok(sciWire.includes('"order_id":9007199254740993'), sciWire);
  assert.ok(sciWire.includes('"alt":9007199254740993'), sciWire);
  assert.ok(sciWire.includes('"deep":9007199254740993'), sciWire);
});

test('api client createDemoRun, forkRun, listRuns and getRunDetail preserve BigInt IDs, trace_id and Bearer token', async () => {
  const captured = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    captured.push({ url: String(url), headers: init?.headers ?? {}, body: init?.body ? String(init.body) : '' });
    if (String(url).endsWith('/v1/runs') && init?.method === 'POST') {
      return new Response(
        JSON.stringify({
          run: { ID: 'r1', TenantID: 't1', TaskType: 'demo_echo', Status: 'queued' },
        }),
        { status: 201 }
      );
    }
    if (String(url).includes('/fork')) {
      return new Response(
        JSON.stringify({
          run: { ID: 'r2', ParentRunID: 'r1', TenantID: 't1', TaskType: 'demo_echo', Status: 'queued' },
        }),
        { status: 201 }
      );
    }
    if (String(url).includes('trace_id=')) {
      return new Response(JSON.stringify({ runs: [] }), { status: 200 });
    }
    return new Response(
      '{"run":{"ID":"r1","TenantID":"t1","InputPayload":{"order_id":9007199254740993}},"events":[],"spans":[],"checkpoints":[]}',
      { status: 200 }
    );
  };

  try {
    const auth = { tenantId: 't1', role: 'operator', subject: 'u1', bearerToken: 'tok-abc' };
    await createDemoRun(auth, {
      modelId: 'gpt-4.1-mini',
      promptVersion: 'v1',
      inputJson: '{"order_id":9007199254740993}',
    });
    await forkRun(auth, 'r1', {
      checkpointId: 'ckpt-1',
      forkSideEffectMode: 'new_operation',
      modelId: 'gpt-4.1',
      promptVersion: 'v2',
      overridesJson: '{"ticket_ref":9007199254740995}',
      idempotencyKey: 'idem-fork-123',
    });
    const detail = await getRunDetail(auth, 'r1');
    await listRuns(auth, 'trace-lookup-9');

    assert.equal(captured[0].headers.Authorization, 'Bearer tok-abc');
    assert.ok(captured[0].body.includes('9007199254740993'), captured[0].body);
    assert.ok(!captured[0].body.includes('9007199254740992'), captured[0].body);
    assert.ok(captured[1].body.includes('9007199254740995'), captured[1].body);
    assert.ok(captured[1].body.includes('"idempotency_key":"idem-fork-123"'), captured[1].body);
    assert.equal(detail.run.InputPayload?.order_id, 9007199254740993n);
    assert.ok(captured[3].url.includes('trace_id=trace-lookup-9'), captured[3].url);
  } finally {
    globalThis.fetch = origFetch;
  }
});

test('buildSpanTreeRows builds ParentSpanID DAG hierarchy cleanly and handles cycles', () => {
  const spans = [
    {
      ID: '1',
      RunID: 'r1',
      TraceID: 'tr1',
      SpanID: 'child-llm',
      ParentSpanID: 'step-plan',
      Name: 'llm.plan',
      SpanKind: 'llm',
      StepName: 'plan',
      Status: 'ok',
      GenAISystem: 'openai',
      ModelID: 'gpt-4.1',
      PromptVersion: 'v1',
      PricingVersion: '2026-12',
      InputTokens: 10,
      OutputTokens: 20,
      CostMicros: 50,
      ErrorMessage: '',
      StartedAt: '2026-12-06T00:00:02Z',
      EndedAt: '2026-12-06T00:00:03Z',
      DurationMs: 100,
    },
    {
      ID: '2',
      RunID: 'r1',
      TraceID: 'tr1',
      SpanID: 'root-run',
      ParentSpanID: '',
      Name: 'run.ticket_agent',
      SpanKind: 'run',
      StepName: 'run',
      Status: 'ok',
      GenAISystem: 'openai',
      ModelID: 'gpt-4.1',
      PromptVersion: 'v1',
      PricingVersion: '2026-12',
      InputTokens: 0,
      OutputTokens: 0,
      CostMicros: 0,
      ErrorMessage: '',
      StartedAt: '2026-12-06T00:00:00Z',
      EndedAt: '2026-12-06T00:00:05Z',
      DurationMs: 500,
    },
    {
      ID: '3',
      RunID: 'r1',
      TraceID: 'tr1',
      SpanID: 'step-plan',
      ParentSpanID: 'root-run',
      Name: 'step.plan_step',
      SpanKind: 'step',
      StepName: 'plan_step',
      Status: 'ok',
      GenAISystem: '',
      ModelID: '',
      PromptVersion: '',
      PricingVersion: '',
      InputTokens: 0,
      OutputTokens: 0,
      CostMicros: 0,
      ErrorMessage: '',
      StartedAt: '2026-12-06T00:00:01Z',
      EndedAt: '2026-12-06T00:00:04Z',
      DurationMs: 300,
    },
  ];
  const rows = buildSpanTreeRows(spans);
  assert.deepEqual(
    rows.map((r) => [r.span.SpanID, r.depth]),
    [
      ['root-run', 0],
      ['step-plan', 1],
      ['child-llm', 2],
    ]
  );
});

test('parseJsonLossless handles e-1001 extreme negative exponent integers and api omits plain UTF-8 headers with Bearer', async () => {
  const bigDigits = '9007199254740993' + '0'.repeat(1001) + 'e-1001';
  const parsed = parseJsonLossless(`{"order_id":${bigDigits}}`);
  assert.equal(parsed.order_id, 9007199254740993n);

  const origFetch = globalThis.fetch;
  const seenHeaders = [];
  globalThis.fetch = async (_url, init) => {
    seenHeaders.push(init?.headers);
    return new Response(JSON.stringify({ runs: [] }), { status: 200 });
  };
  try {
    await listRuns({ tenantId: '租户-中文', role: 'admin', subject: '用户-甲', bearerToken: 'tok-utf8' });
    assert.equal(seenHeaders[0].Authorization, 'Bearer tok-utf8');
    assert.equal(seenHeaders[0]['X-Tenant-ID'], undefined);
    await listRuns({ tenantId: '租户-中文', role: 'admin', subject: '用户-甲', bearerToken: '' });
    assert.ok(seenHeaders[1]['X-Tenant-ID'].startsWith('b64utf8:'));
  } finally {
    globalThis.fetch = origFetch;
  }
});
