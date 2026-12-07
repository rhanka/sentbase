/** Key-encryption-key ports (§3.2). References only: the suite never sees a KEK in a receipt. */

export interface KekRef {
  providerId: string;
  keyId: string;
  version: string;
}

export interface KekProviderV1 {
  readonly v: 1;
  activeKeyRef(): Promise<KekRef>;
  wrap(ref: KekRef, dataKey: Uint8Array, aad: Uint8Array): Promise<Uint8Array>;
  unwrap(ref: KekRef, wrapped: Uint8Array, aad: Uint8Array): Promise<Uint8Array>;
}

export interface KekObservation {
  wrap: number;
  unwrap: number;
}

export interface KekHold {
  /** Resolves when the next call of the held operation reaches the provider. */
  reached: Promise<void>;
  release(): void;
}

export interface InstrumentedKekProviderV1 extends KekProviderV1 {
  /** A copy of every data key given to `wrap()` or returned by `unwrap()`, in observation order. */
  observedDataKeys(): Uint8Array[];
  calls(): KekObservation;
  /** Suspends the next call of `op` until `release()` is called. */
  hold(op: "wrap" | "unwrap"): KekHold;
}

export type KekVariant = "active" | "missing" | "empty" | "known-fallback";

export interface KekHarness {
  /** The instance wired into the library for variant `active`. */
  provider: InstrumentedKekProviderV1;
  /** Makes a new active version; previous versions still unwrap. */
  rotate(): Promise<KekRef>;
  /** Unwrap under `ref` now fails. */
  retire(ref: KekRef): Promise<void>;
  /** Undoes `retire(ref)`. */
  restore(ref: KekRef): Promise<void>;
  /** Raw test KEK bytes for the `c10` scan; empty for a remote KMS. */
  testMaterial(): Uint8Array[];
}
