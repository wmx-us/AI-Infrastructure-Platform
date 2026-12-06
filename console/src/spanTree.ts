import type { SpanRecord } from './types';

export interface SpanTreeRow {
  span: SpanRecord;
  depth: number;
  hasChildren: boolean;
}

/**
 * Organizes flat OTel SpanRecords into depth-first hierarchy rows keyed by
 * ParentSpanID -> SpanID while preserving chronological order among siblings
 * and guarding against orphan or cyclic parent links.
 */
export function buildSpanTreeRows(spans: SpanRecord[]): SpanTreeRow[] {
  if (!spans || spans.length === 0) return [];

  const bySpanId = new Map<string, SpanRecord>();
  for (const sp of spans) {
    if (sp.SpanID && !bySpanId.has(sp.SpanID)) {
      bySpanId.set(sp.SpanID, sp);
    }
  }

  const childrenByParent = new Map<string, SpanRecord[]>();
  const roots: SpanRecord[] = [];

  for (const sp of spans) {
    const parentId = sp.ParentSpanID;
    if (parentId && parentId !== sp.SpanID && bySpanId.has(parentId)) {
      const bucket = childrenByParent.get(parentId) ?? [];
      bucket.push(sp);
      childrenByParent.set(parentId, bucket);
    } else {
      roots.push(sp);
    }
  }

  const sortChronologically = (list: SpanRecord[]) =>
    list.sort((a, b) => a.StartedAt.localeCompare(b.StartedAt));

  sortChronologically(roots);
  for (const bucket of childrenByParent.values()) {
    sortChronologically(bucket);
  }

  const rows: SpanTreeRow[] = [];
  const visited = new Set<string>();

  function visit(sp: SpanRecord, depth: number) {
    const key = sp.SpanID || sp.ID;
    if (visited.has(key)) return;
    visited.add(key);

    const children = sp.SpanID ? childrenByParent.get(sp.SpanID) ?? [] : [];
    rows.push({
      span: sp,
      depth,
      hasChildren: children.length > 0,
    });
    for (const child of children) {
      visit(child, depth + 1);
    }
  }

  for (const root of roots) {
    visit(root, 0);
  }
  // Safety pass in case a disconnected cycle existed among non-roots.
  for (const sp of spans) {
    const key = sp.SpanID || sp.ID;
    if (!visited.has(key)) {
      visit(sp, 0);
    }
  }
  return rows;
}
