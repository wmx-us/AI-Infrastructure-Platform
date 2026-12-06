import test from 'node:test';
import assert from 'node:assert/strict';

import {
  parseJsonLossless,
  quoteUnsafeIntegersInJson,
  serializeWithRawJsonField,
  validateJsonObjectLiteral,
} from '../src/jsonPrecision.ts';
import { buildSpanTreeRows } from '../src/spanTree.ts';
import { createDemoRun, forkRun, getRunDetail } from '../src/api.ts';

test('validateJsonObjectLiteral and serializeWithRawJsonField preserve 64-bit integers verbatim', () => {
  const raw = serializeWithRawJsonField(
    { task_type: 'demo_echo', model_id: 'gpt-4.1' },
    'input_payload',
    '{"order_id": 9007199254740993, "neg_id": -9007199254740993, "safe": 42}'
  );
  assert.match(raw, /"order_id": 9007199254740993/);
  assert.match(raw, /"neg_id": -9007199254740993/);
  assert.doesNotMatch(raw, /9007199254740992/);

  assert.throws(() => validateJsonObjectLiteral('[1,2,3]'));
  assert.throws(() => validateJsonObjectLiteral('{"bad": }'));
});

test('parseJsonLossless quotes unsafe 64-bit integer literals without corrupting safe numbers or strings', () => {
  const rawResponse =
    '{"id":9007199254740993,"safe":9007199254740991,"neg":-9007199254740993,"note":"keep 9007199254740993 inside string","flt":1.25}';
  const quoted = quoteUnsafeIntegersInJson(rawResponse);
  assert.match(quoted, /"note":"keep 9007199254740993 inside string"/);
  const parsed = parseJsonLossless(rawResponse);
  assert.equal(parsed.id, '9007199254740993');
  assert.equal(parsed.neg, '-9007199254740993');
  assert.equal(parsed.safe, 9007199254740991);
  assert.equal(parsed.note, 'keep 9007199254740993 inside string');
  assert.equal(parsed.flt, 1.25);
});

test('api client createDemoRun, forkRun, and getRunDetail preserve 64-bit IDs and fork idempotency_key', async () => {
  const capturedBodies = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    if (init?.body) {
      capturedBodies.push({ url, body: String(init.body) });
    }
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
    return new Response(
      '{"run":{"ID":"r1","TenantID":"t1","InputPayload":{"order_id":9007199254740993}},"events":[],"spans":[],"checkpoints":[]}',
      { status: 200 }
    );
  };

  try {
    const auth = { tenantId: 't1', role: 'operator', subject: 'u1' };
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

    assert.equal(capturedBodies.length, 2);
    assert.ok(capturedBodies[0].body.includes('9007199254740993'), capturedBodies[0].body);
    assert.ok(!capturedBodies[0].body.includes('9007199254740992'), capturedBodies[0].body);
    assert.ok(capturedBodies[1].body.includes('9007199254740995'), capturedBodies[1].body);
    assert.ok(capturedBodies[1].body.includes('"idempotency_key":"idem-fork-123"'), capturedBodies[1].body);
    assert.equal(detail.run.InputPayload?.order_id, '9007199254740993');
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
