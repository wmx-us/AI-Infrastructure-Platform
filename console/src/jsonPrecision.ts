const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);
const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);

/**
 * Recursive-descent RFC-8259 JSON parser that decodes integers outside
 * [Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER] as native BigInt values
 * instead of rounding them through IEEE-754 float64 or converting them to strings.
 */
export function parseJsonLossless<T>(rawJson: string): T {
  let pos = 0;
  const n = rawJson.length;

  function skipWS() {
    while (pos < n && (rawJson[pos] === ' ' || rawJson[pos] === '\t' || rawJson[pos] === '\n' || rawJson[pos] === '\r')) {
      pos++;
    }
  }

  function parseValue(): unknown {
    skipWS();
    if (pos >= n) throw new SyntaxError('Unexpected end of JSON input');
    const ch = rawJson[pos];
    if (ch === '{') return parseObject();
    if (ch === '[') return parseArray();
    if (ch === '"') return parseString();
    if (ch === 't') {
      if (rawJson.startsWith('true', pos)) {
        pos += 4;
        return true;
      }
      throw new SyntaxError(`Unexpected token at position ${pos}`);
    }
    if (ch === 'f') {
      if (rawJson.startsWith('false', pos)) {
        pos += 5;
        return false;
      }
      throw new SyntaxError(`Unexpected token at position ${pos}`);
    }
    if (ch === 'n') {
      if (rawJson.startsWith('null', pos)) {
        pos += 4;
        return null;
      }
      throw new SyntaxError(`Unexpected token at position ${pos}`);
    }
    if (ch === '-' || (ch >= '0' && ch <= '9')) return parseNumber();
    throw new SyntaxError(`Unexpected character ${JSON.stringify(ch)} at position ${pos}`);
  }

  function parseString(): string {
    // Let standard JSON.parse decode escaped unicode/control sequences accurately.
    const start = pos;
    pos++; // skip opening '"'
    while (pos < n) {
      const c = rawJson[pos];
      if (c === '\\') {
        pos += 2;
        continue;
      }
      if (c === '"') {
        pos++;
        return JSON.parse(rawJson.slice(start, pos)) as string;
      }
      pos++;
    }
    throw new SyntaxError(`Unterminated string starting at position ${start}`);
  }

  function parseNumber(): number | bigint {
    const start = pos;
    if (rawJson[pos] === '-') pos++;
    const digitStart = pos;
    if (pos >= n || rawJson[pos] < '0' || rawJson[pos] > '9') {
      throw new SyntaxError(`Invalid number at position ${start}`);
    }
    if (rawJson[pos] === '0') {
      pos++;
    } else {
      while (pos < n && rawJson[pos] >= '0' && rawJson[pos] <= '9') pos++;
    }
    let isFloat = false;
    if (pos < n && rawJson[pos] === '.') {
      isFloat = true;
      pos++;
      if (pos >= n || rawJson[pos] < '0' || rawJson[pos] > '9') {
        throw new SyntaxError(`Invalid fraction in number at position ${start}`);
      }
      while (pos < n && rawJson[pos] >= '0' && rawJson[pos] <= '9') pos++;
    }
    if (pos < n && (rawJson[pos] === 'e' || rawJson[pos] === 'E')) {
      isFloat = true;
      pos++;
      if (pos < n && (rawJson[pos] === '+' || rawJson[pos] === '-')) pos++;
      if (pos >= n || rawJson[pos] < '0' || rawJson[pos] > '9') {
        throw new SyntaxError(`Invalid exponent in number at position ${start}`);
      }
      while (pos < n && rawJson[pos] >= '0' && rawJson[pos] <= '9') pos++;
    }

    const token = rawJson.slice(start, pos);
    if (!isFloat && pos - digitStart >= 16) {
      const big = BigInt(token);
      if (big > MAX_SAFE || big < MIN_SAFE) {
        return big;
      }
    }
    if (isFloat) {
      const exactBig = tryParseExactBigIntFromFloat(token);
      if (exactBig !== null) {
        return exactBig;
      }
    }
    return Number(token);
  }

  function tryParseExactBigIntFromFloat(token: string): bigint | null {
    const eIdx = token.search(/[eE]/);
    const mantissa = eIdx >= 0 ? token.slice(0, eIdx) : token;
    const exp = eIdx >= 0 ? Number.parseInt(token.slice(eIdx + 1), 10) : 0;
    if (!Number.isSafeInteger(exp) || Math.abs(exp) > 100000) return null;
    const sign = mantissa.startsWith('-') ? '-' : '';
    const unsigned = sign ? mantissa.slice(1) : mantissa;
    const dotIdx = unsigned.indexOf('.');
    const intPart = dotIdx >= 0 ? unsigned.slice(0, dotIdx) : unsigned;
    const fracPart = dotIdx >= 0 ? unsigned.slice(dotIdx + 1) : '';
    const rawDigits = intPart + fracPart;
    const shift = exp - fracPart.length;

    let intDigits: string;
    if (shift >= 0) {
      if (shift > 10000) return null;
      intDigits = rawDigits + '0'.repeat(shift);
    } else {
      const cut = rawDigits.length + shift;
      if (cut <= 0) return null;
      const dropped = rawDigits.slice(cut);
      if (!/^0+$/.test(dropped)) return null;
      intDigits = rawDigits.slice(0, cut);
    }
    const big = BigInt((sign || '') + intDigits);
    if (big > MAX_SAFE || big < MIN_SAFE) {
      return big;
    }
    return null;
  }

  function parseArray(): unknown[] {
    pos++; // skip '['
    skipWS();
    const arr: unknown[] = [];
    if (rawJson[pos] === ']') {
      pos++;
      return arr;
    }
    while (true) {
      arr.push(parseValue());
      skipWS();
      if (rawJson[pos] === ',') {
        pos++;
        continue;
      }
      if (rawJson[pos] === ']') {
        pos++;
        return arr;
      }
      throw new SyntaxError(`Expected ',' or ']' at position ${pos}`);
    }
  }

  function parseObject(): Record<string, unknown> {
    pos++; // skip '{'
    skipWS();
    const obj: Record<string, unknown> = {};
    if (rawJson[pos] === '}') {
      pos++;
      return obj;
    }
    while (true) {
      skipWS();
      if (rawJson[pos] !== '"') {
        throw new SyntaxError(`Expected object key string at position ${pos}`);
      }
      const key = parseString();
      skipWS();
      if (rawJson[pos] !== ':') {
        throw new SyntaxError(`Expected ':' after key at position ${pos}`);
      }
      pos++;
      obj[key] = parseValue();
      skipWS();
      if (rawJson[pos] === ',') {
        pos++;
        continue;
      }
      if (rawJson[pos] === '}') {
        pos++;
        return obj;
      }
      throw new SyntaxError(`Expected ',' or '}' at position ${pos}`);
    }
  }

  const result = parseValue();
  skipWS();
  if (pos !== n) {
    throw new SyntaxError(`Unexpected trailing token at position ${pos}`);
  }
  return result as T;
}

/**
 * Serializes any JSON value including BigInt into RFC-8259 JSON, emitting BigInt
 * fields as bare numeric integer tokens (never quotes).
 */
export function stringifyJsonLossless(value: unknown): string {
  if (value === null || value === undefined) return 'null';
  if (typeof value === 'bigint') return value.toString();
  if (Array.isArray(value)) {
    return `[${value.map((item) => (item === undefined ? 'null' : stringifyJsonLossless(item))).join(',')}]`;
  }
  if (typeof value === 'object') {
    const parts: string[] = [];
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (v === undefined || typeof v === 'function' || typeof v === 'symbol') continue;
      parts.push(`${JSON.stringify(k)}:${stringifyJsonLossless(v)}`);
    }
    return `{${parts.join(',')}}`;
  }
  return JSON.stringify(value);
}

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
    parsed = parseJsonLossless<unknown>(trimmed);
  } catch (err) {
    throw new Error(`Invalid JSON object: ${err instanceof Error ? err.message : String(err)}`);
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('JSON input must decode to an object');
  }
  return stringifyJsonLossless(parsed);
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
  const entries = Object.entries(envelope).map(([k, v]) => `${JSON.stringify(k)}:${stringifyJsonLossless(v)}`);
  entries.push(`${JSON.stringify(fieldName)}:${validObjLiteral}`);
  return `{${entries.join(',')}}`;
}
