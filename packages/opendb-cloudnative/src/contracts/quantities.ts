// Kubernetes DecimalSI, BinarySI and DecimalExponent. Keep the decimal significand exact.
export const quantityPattern = /^([+-]?)(\d+(?:\.\d*)?|\.\d+)([eE][+-]?\d+|[KMGTPE]i|[numkMGTPE])?$/;
const decimalPower: Record<string, number> = { n: -9, u: -6, m: -3, "": 0, k: 3, M: 6, G: 9, T: 12, P: 15, E: 18 };
export const nanosPerUnit = 1_000_000_000n;
export const nanosPerMilli = 1_000_000n;
const maxNanos = ((1n << 63n) - 1n) * nanosPerUnit;

export function quantityNanos(value: string): bigint {
  const match = quantityPattern.exec(value);
  if (!match || match[0] !== value) throw new Error("Invalid Kubernetes quantity");
  const [whole, fraction = ""] = match[2]!.split(".");
  let digits = BigInt(whole + fraction);
  if (digits === 0n) return 0n;
  const suffix = match[3] ?? "";
  let power = 9n - BigInt(fraction.length);
  if (suffix.endsWith("i")) digits *= 1024n ** BigInt("KMGTPE".indexOf(suffix[0]!) + 1);
  else power += suffix in decimalPower ? BigInt(decimalPower[suffix]!) : BigInt(suffix.slice(1));
  const length = BigInt(String(digits).length);
  if (length + power > 28n) throw new Error("Quantity exceeds Kubernetes capacity");
  // Kubernetes rounds nonzero sub-nanounit quantities away from zero.
  const nanos = power >= 0n ? digits * 10n ** power :
    -power >= length ? 1n : (digits - 1n) / 10n ** -power + 1n;
  if (nanos > maxNanos) throw new Error("Quantity exceeds Kubernetes capacity");
  return match[1] === "-" ? -nanos : nanos;
}

function allocation(value: string, unit: bigint): number {
  const nanos = quantityNanos(value);
  const count = Number(nanos > 0n ? (nanos - 1n) / unit + 1n : nanos);
  if (count < 0 || !Number.isSafeInteger(count)) throw new Error("Invalid allocation quantity");
  return count;
}
export const quantityBytes = (value: string) => allocation(value, nanosPerUnit);
export const cpuMillis = (value: string) => allocation(value, nanosPerMilli);
