const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);

/**
 * Validates that rawText is a strict RFC-8259 JSON object literal and returns
 * its trimmed source string without passing integers through JS Number.
 */
export function validateJsonObjectLiteral(rawText: string): string {
  const trimmed = rawText.trim();
  if (!trimmed.startsWith('{') || !trimmed.endsWith('}')) {
    throw new Error('JSON input must be a JSON object literal starting with { and ending with }');
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(trimmed);
  } catch (err) {
    throw new Error(`Invalid JSON object: ${err instanceof Error ? err.message : String(err)}`);
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('JSON input must decode to an object');
  }
  return trimmed;
}

/**
 * Serializes an envelope object while embedding a raw pre-validated JSON object
 * field verbatim so 64-bit integer literals inside that field never round through
 * IEEE-754 float64.
 */
export function serializeWithRawJsonField(
  envelope: Record<string, unknown>,
  fieldName: string,
  rawJsonObjectText: string
): string {
  const validObjLiteral = validateJsonObjectLiteral(rawJsonObjectText);
  const entries = Object.entries(envelope).map(([k, v]) => `${JSON.stringify(k)}:${JSON.stringify(v)}`);
  entries.push(`${JSON.stringify(fieldName)}:${validObjLiteral}`);
  return `{${entries.join(',')}}`;
}

/**
 * Scans a raw JSON text and quotes any integer token whose numeric magnitude
 * exceeds Number.MAX_SAFE_INTEGER (outside string literals), preventing silent
 * precision loss when decoding API responses via JSON.parse.
 */
export function quoteUnsafeIntegersInJson(rawJson: string): string {
  if (!rawJson) return rawJson;
  let out = '';
  let i = 0;
  const n = rawJson.length;

  while (i < n) {
    const ch = rawJson[i];
    if (ch === '"') {
      // Copy full string literal verbatim, preserving escapes.
      const start = i;
      i++;
      while (i < n) {
        const c = rawJson[i];
        if (c === '\\') {
          i += 2;
          continue;
        }
        if (c === '"') {
          i++;
          break;
        }
        i++;
      }
      out += rawJson.slice(start, i);
      continue;
    }

    const prev = i > 0 ? rawJson[i - 1] : '';
    const isNumStart =
      (ch === '-' || (ch >= '0' && ch <= '9')) &&
      (prev === '' || '[:,[\t\n\r '.includes(prev));

    if (isNumStart) {
      let j = i;
      if (rawJson[j] === '-') j++;
      const digitStart = j;
      while (j < n && rawJson[j] >= '0' && rawJson[j] <= '9') {
        j++;
      }
      const next = j < n ? rawJson[j] : '';
      const isPureInteger =
        j > digitStart && next !== '.' && next !== 'e' && next !== 'E';

      if (isPureInteger) {
        const token = rawJson.slice(i, j);
        // Only integers with >= 16 digits can exceed MAX_SAFE_INTEGER (9007199254740991).
        if (j - digitStart >= 16) {
          const val = BigInt(token);
          if (val > MAX_SAFE || val < MIN_SAFE) {
            out += `"${token}"`;
            i = j;
            continue;
          }
        }
      }
      out += rawJson.slice(i, j);
      i = j;
      continue;
    }

    out += ch;
    i++;
  }
  return out;
}

export function parseJsonLossless<T>(rawJson: string): T {
  const safeJson = quoteUnsafeIntegersInJson(rawJson);
  return JSON.parse(safeJson) as T;
}
