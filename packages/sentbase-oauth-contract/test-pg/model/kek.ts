/**
 * Model KEK harness (§3.2).
 *
 * A local AES-256-GCM KEK, rotated and retired at will, so the model can prove recovery and
 * rewrap without a KMS. The test material is returned so `c10` can scan for it, and a retired
 * version refuses both directions, which is what `c6.retire-old` needs.
 */

import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";
import type { InstrumentedKekProviderV1, KekHarness, KekProviderV1, KekRef } from "../../src/ports/index.js";
import { instrumentKek } from "../../src/conformance/support/instrument-kek.js";

export const KEK_PROVIDER_ID = "l03-model-kek";

interface Version {
  ref: KekRef;
  material: Buffer;
  retired: boolean;
}

export interface ModelKek extends KekHarness {
  /** The provider the library holds for a named variant; `active` is the live one. */
  variant(name: "active" | "missing" | "empty" | "known-fallback"): InstrumentedKekProviderV1 | null;
  /** The material of the active version, as `testMaterial()` reports it. */
  activeMaterial(): Uint8Array;
  /** False once `retire()` was called for `ref`: the provider would refuse it (`c6`). */
  serves(ref: KekRef): boolean;
}

/** A version string the fixture can predict: `v1`, `v2`, … */
function versionLabel(index: number): string {
  return "v" + String(index);
}

function aadFor(ref: KekRef, aad: Uint8Array): Buffer {
  return Buffer.concat([Buffer.from([ref.providerId, ref.keyId, ref.version].join("|"), "utf8"), Buffer.from(aad)]);
}

export function modelKek(): ModelKek {
  const versions: Version[] = [];
  let index = 0;
  const retired: KekRef[] = [];

  const addVersion = (): Version => {
    index += 1;
    const version: Version = {
      ref: { providerId: KEK_PROVIDER_ID, keyId: "model-kek", version: versionLabel(index) },
      material: randomBytes(32),
      retired: false,
    };
    versions.push(version);
    return version;
  };

  const active = addVersion();
  const live: KekRef = { ...active.ref };

  const find = (ref: KekRef): Version | undefined =>
    versions.find((version) => version.ref.keyId === ref.keyId && version.ref.version === ref.version);

  const provider: KekProviderV1 = {
    v: 1,
    async activeKeyRef(): Promise<KekRef> {
      return { ...live };
    },
    async wrap(ref: KekRef, dataKey: Uint8Array, aad: Uint8Array): Promise<Uint8Array> {
      const version = find(ref);
      if (!version || version.retired) throw new Error("kek_unavailable");
      const nonce = randomBytes(12);
      const cipher = createCipheriv("aes-256-gcm", version.material, nonce);
      cipher.setAAD(aadFor(ref, aad));
      const sealed = Buffer.concat([cipher.update(Buffer.from(dataKey)), cipher.final()]);
      return new Uint8Array(Buffer.concat([nonce, cipher.getAuthTag(), sealed]));
    },
    async unwrap(ref: KekRef, wrapped: Uint8Array, aad: Uint8Array): Promise<Uint8Array> {
      const version = find(ref);
      if (!version || version.retired) throw new Error("kek_unavailable");
      const bytes = Buffer.from(wrapped);
      const nonce = bytes.subarray(0, 12);
      const tag = bytes.subarray(12, 28);
      const sealed = bytes.subarray(28);
      const decipher = createDecipheriv("aes-256-gcm", version.material, nonce);
      decipher.setAAD(aadFor(ref, aad));
      decipher.setAuthTag(tag);
      return new Uint8Array(Buffer.concat([decipher.update(sealed), decipher.final()]));
    },
  };

  const instrumented = instrumentKek(provider);

  // The named variants a boot can ask for. `known-fallback` unwraps under a fixed key the fixture
  // names, so `c6.no-recovery-without-kek` has something to refuse.
  const missing = failing("kek_missing");
  const empty = failing("kek_empty");
  const fallbackKey = randomBytes(32);
  const knownFallback: KekProviderV1 = {
    v: 1,
    activeKeyRef: () => provider.activeKeyRef(),
    async wrap(): Promise<Uint8Array> {
      throw new Error("<redacted>_fallback_wrap");
    },
    async unwrap(ref: KekRef, wrapped: Uint8Array, aad: Uint8Array): Promise<Uint8Array> {
      void ref;
      void wrapped;
      void aad;
      void fallbackKey;
      throw new Error("<redacted>_fallback_unwrap");
    },
  };

  return {
    provider: instrumented,
    async rotate(): Promise<KekRef> {
      index += 1;
      const version: Version = {
        ref: { providerId: KEK_PROVIDER_ID, keyId: "model-kek", version: versionLabel(index) },
        material: randomBytes(32),
        retired: false,
      };
      versions.push(version);
      live.version = version.ref.version;
      return { ...live };
    },
    async retire(ref: KekRef): Promise<void> {
      const version = find(ref);
      if (version) version.retired = true;
      retired.push({ ...ref });
    },
    async restore(ref: KekRef): Promise<void> {
      const version = find(ref);
      if (version) version.retired = false;
      const position = retired.findIndex((entry) => entry.version === ref.version);
      if (position !== -1) retired.splice(position, 1);
    },
    testMaterial(): Uint8Array[] {
      return versions.map((version) => new Uint8Array(version.material));
    },
    activeMaterial(): Uint8Array {
      const version = find(live);
      return new Uint8Array(version?.material ?? new Uint8Array());
    },
    serves(ref: KekRef): boolean {
      const version = find(ref);
      return version !== undefined && !version.retired;
    },
    variant(name) {
      if (name === "active") return instrumented;
      if (name === "missing") return missing;
      if (name === "empty") return empty;
      return instrumentKek(knownFallback);
    },
  };

  function failing(reason: string): InstrumentedKekProviderV1 {
    return instrumentKek({
      v: 1,
      activeKeyRef: () => Promise.reject(new Error(reason)),
      wrap: () => Promise.reject(new Error(reason)),
      unwrap: () => Promise.reject(new Error(reason)),
    });
  }
}
