/**
 * KEK observation instrument (§3.2).
 *
 * The suite, not the host, supplies the recorder: the provider the library holds is wrapped
 * once, and every data key crossing `wrap()` or `unwrap()` is copied at observation time. A
 * library that zeroes its borrowed buffer afterwards therefore cannot erase the evidence.
 *
 * `hold()` is the deterministic overlap of `c6.rewrap-online`: the next call of the chosen
 * operation suspends inside the provider until the suite releases it, so "sign while a rewrap
 * is in flight" needs no timing assumption and no knowledge of how envelopes are stored.
 */

import type {
  InstrumentedKekProviderV1,
  KekHold,
  KekObservation,
  KekProviderV1,
  KekRef,
} from "../../ports/index.js";

export const KEK_INSTRUMENT_BRAND = Symbol.for("sentbase.l0-3.instrument-kek");

export function instrumentKek(provider: KekProviderV1): InstrumentedKekProviderV1 {
  const observed: Uint8Array[] = [];
  const calls: KekObservation = { wrap: 0, unwrap: 0 };
  const holds = new Map<"wrap" | "unwrap", KekHold>();

  const observe = (dataKey: Uint8Array): void => {
    observed.push(new Uint8Array(dataKey));
  };

  const awaitHold = async (op: "wrap" | "unwrap"): Promise<void> => {
    const hold = holds.get(op);
    if (!hold) return;
    holds.delete(op);
    signalReached(hold);
    await gateOf(hold);
  };

  const instrumented: InstrumentedKekProviderV1 & Record<PropertyKey, unknown> = {
    v: 1,
    activeKeyRef(): Promise<KekRef> {
      return provider.activeKeyRef();
    },
    async wrap(ref: KekRef, dataKey: Uint8Array, aad: Uint8Array): Promise<Uint8Array> {
      calls.wrap++;
      observe(dataKey);
      await awaitHold("wrap");
      return provider.wrap(ref, dataKey, aad);
    },
    async unwrap(ref: KekRef, wrapped: Uint8Array, aad: Uint8Array): Promise<Uint8Array> {
      calls.unwrap++;
      await awaitHold("unwrap");
      const dataKey = await provider.unwrap(ref, wrapped, aad);
      observe(dataKey);
      return dataKey;
    },
    observedDataKeys(): Uint8Array[] {
      return observed.map((dataKey) => new Uint8Array(dataKey));
    },
    calls(): KekObservation {
      return { wrap: calls.wrap, unwrap: calls.unwrap };
    },
    hold(op: "wrap" | "unwrap"): KekHold {
      let signalReached!: () => void;
      let openGate!: () => void;
      const reached = new Promise<void>((resolve) => {
        signalReached = resolve;
      });
      const gate = new Promise<void>((resolve) => {
        openGate = resolve;
      });
      const hold: KekHold & { gate: Promise<void>; open: () => void; signal: () => void } = {
        reached,
        gate,
        // `reached` fires when the call arrives; the gate opens on `release()`.
        signal: signalReached,
        open: openGate,
        release(): void {
          signalReached();
          openGate();
        },
      };
      holds.set(op, hold);
      return hold;
    },
  };
  instrumented[KEK_INSTRUMENT_BRAND] = true;
  return instrumented as InstrumentedKekProviderV1;
}

/**
 * The gate a held call waits for. `reached` tells the suite the call arrived; `release()` opens
 * the gate and also resolves `reached`, so a suite that never awaits it cannot deadlock the run.
 */
function gateOf(hold: KekHold): Promise<void> {
  return (hold as KekHold & { gate?: Promise<void> }).gate ?? Promise.resolve();
}

function signalReached(hold: KekHold): void {
  (hold as KekHold & { signal?: () => void }).signal?.();
}

/** True when this object came out of `instrumentKek`. */
export function instrumentKekBranded(provider: unknown): boolean {
  return (
    typeof provider === "object" && provider !== null && (provider as Record<PropertyKey, unknown>)[KEK_INSTRUMENT_BRAND] === true
  );
}
