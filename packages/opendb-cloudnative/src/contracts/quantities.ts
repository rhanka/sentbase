export const cpuPattern = /^(?:[1-9]\d*m|(?:0|[1-9]\d*)(?:\.\d{1,3})?)$/;
export const bytesPattern = /^[1-9]\d*(?:[KMGT]i|[kMGT])?$/;
const units: Record<string, number> = {
  "": 1,
  Ki: 1024,
  Mi: 1024 ** 2,
  Gi: 1024 ** 3,
  Ti: 1024 ** 4,
  k: 1000,
  M: 1000 ** 2,
  G: 1000 ** 3,
  T: 1000 ** 4,
};

// V1 uses whole bytes (optionally scaled) and CPU to millicore precision.
export function quantityBytes(value: string): number {
  const unit = value.replace(/^\d+/, "");
  const n = Number.parseInt(value, 10) * (units[unit] ?? NaN);
  if (!bytesPattern.test(value) || !Number.isSafeInteger(n)) throw new Error("Invalid byte quantity");
  return n;
}

export function cpuMillis(value: string): number {
  const n = value.endsWith("m") ? Number.parseInt(value, 10) : Math.round(Number(value) * 1000);
  if (!cpuPattern.test(value) || !Number.isSafeInteger(n) || n <= 0) throw new Error("Invalid CPU request");
  return n;
}
