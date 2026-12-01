export type FieldValue = number | bigint | Uint8Array;
export type Fields = Map<number, FieldValue[]>;

export interface ProtobufDecodeOptions {
  readonly maxBytes?: number;
  readonly maxFields?: number;
}

const DEFAULT_MAX_PROTOBUF_BYTES = 8 * 1024 * 1024;
const DEFAULT_MAX_PROTOBUF_FIELDS = 16_384;
const MAX_JS_TIMESTAMP_MS = 8_640_000_000_000_000;

export function fields(bytes: Uint8Array, options?: ProtobufDecodeOptions): Fields {
  const maxBytes = options?.maxBytes ?? DEFAULT_MAX_PROTOBUF_BYTES;
  const maxFields = options?.maxFields ?? DEFAULT_MAX_PROTOBUF_FIELDS;
  if (bytes.byteLength > maxBytes) {
    throw new Error("Antigravity protobuf payload exceeds maximum size");
  }
  let offset = 0;
  let fieldCount = 0;
  const result: Fields = new Map();
  const varint = () => {
    let value = 0n;
    for (let shift = 0n; shift < 70n; shift += 7n) {
      const byte = bytes[offset++];
      if (byte === undefined || (shift === 63n && byte > 1)) {
        throw new Error("Invalid Antigravity protobuf varint");
      }
      value |= BigInt(byte & 127) << shift;
      if (byte < 128) {
        return value > BigInt(Number.MAX_SAFE_INTEGER) ? value : Number(value);
      }
    }
    throw new Error("Invalid Antigravity protobuf varint");
  };
  while (offset < bytes.length) {
    fieldCount += 1;
    if (fieldCount > maxFields) {
      throw new Error("Antigravity protobuf field count exceeds maximum");
    }
    const tag = varint();
    if (typeof tag !== "number") throw new Error("Invalid protobuf field");
    const number = Math.floor(tag / 8);
    const wire = tag % 8;
    if (number === 0) throw new Error("Invalid protobuf field");
    let value: FieldValue;
    if (wire === 0) {
      value = varint();
    } else if (wire === 1 || wire === 5 || wire === 2) {
      const length = wire === 2 ? varint() : wire === 1 ? 8 : 4;
      if (typeof length !== "number" || length < 0) {
        throw new Error("Invalid protobuf field length");
      }
      if (length > bytes.length - offset) throw new Error("Truncated protobuf field");
      value = bytes.subarray(offset, offset + length);
      offset += length;
      if (wire !== 2) continue;
    } else {
      throw new Error("Unsupported protobuf wire type");
    }
    const entries = result.get(number) ?? [];
    entries.push(value);
    result.set(number, entries);
  }
  return result;
}

export const numberAt = (value: Fields, key: number): number => {
  const entry = value.get(key)?.[0];
  return typeof entry === "number" ? entry : 0;
};

export const bytesAt = (value: Fields, key: number): Uint8Array | undefined => {
  const entry = value.get(key)?.[0];
  return entry instanceof Uint8Array ? entry : undefined;
};

export const nested = (value: Fields, key: number, options?: ProtobufDecodeOptions): Fields => {
  const bytes = bytesAt(value, key);
  return bytes === undefined ? new Map<number, FieldValue[]>() : fields(bytes, options);
};

export const textAt = (value: Fields, key: number): string => {
  const bytes = bytesAt(value, key);
  return bytes === undefined ? "" : new TextDecoder("utf-8", { fatal: true }).decode(bytes).trim();
};

export const timestamp = (value: Fields): number | null => {
  const seconds = numberAt(value, 1);
  if (seconds <= 0) return null;
  const nanos = numberAt(value, 2);
  if (nanos < 0 || nanos >= 1_000_000_000) return null;
  const ms = seconds * 1000 + Math.floor(nanos / 1_000_000);
  return Number.isSafeInteger(ms) && ms > 0 && ms <= MAX_JS_TIMESTAMP_MS ? ms : null;
};
