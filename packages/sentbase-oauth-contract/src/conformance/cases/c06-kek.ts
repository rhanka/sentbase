/**
 * C6 · KEK recovery and rotation (§5.2).
 *
 * Proves that a library refuses to boot on a missing, empty, or known-fallback KEK without
 * touching any manifest table, rewraps envelopes online without blocking concurrent signing,
 * resumes an interrupted rewrap, retires unused KEK versions, recovers keys with every subject
 * closed (`recoverySource: "live-schema"`), and refuses recovery/signing when all referenced KEK
 * versions are retired until restored.
 */

import type { KekRef } from "../../ports/index.js";
import { assert, equal, type CaseDefinition, type CaseRun } from "../support/case-run.js";
import { CheckFailure } from "../support/check-context.js";
import { captureKeys } from "../support/keys.js";
import { isSupportedAlg, probePayload, signJws, verifyJws } from "../support/verify.js";

const T = (seconds: number) => seconds * 1000;

async function raceTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new CheckFailure("timeout", "sign-blocked-by-rewrap")), ms);
      }),
    ]);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

async function ensureActiveAndMultiple(run: CaseRun): Promise<void> {
  const subject = await run.boot();
  if ((await subject.jwks.activeKid()) === null) {
    const first = await subject.jwks.create();
    await captureKeys(run, run.schema, await subject.jwks.listPublic());
    run.advance(T(run.hostPolicy.jwksPropagationSeconds));
    const act = await subject.jwks.activate(first.kid);
    assert(act.ok, "c6 bootstrap activate", act.ok ? "" : act.error.code, "refused");
  }
  while ((await subject.jwks.envelopeRefs()).length < 2) {
    await subject.jwks.create();
    await captureKeys(run, run.schema, await subject.jwks.listPublic());
  }
  await run.close(subject);
}

function registerKekMaterial(run: CaseRun): void {
  for (const material of run.fixture.kek.testMaterial()) {
    if (material.byteLength >= 16) run.registry.add("kek", material);
  }
}

export const caseC6: CaseDefinition = {
  id: "C6",
  checks: [
    {
      id: "c6.refuse-startup",
      async run(run) {
        const tableNames = run.manifest.tables;
        const manifestPattern = new RegExp(`\\b(${tableNames.map((t) => t.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")).join("|")})\\b`, "i");
        const cases = [
          { variant: "missing" as const, expected: "kek_unavailable" },
          { variant: "empty" as const, expected: "kek_refused" },
          { variant: "known-fallback" as const, expected: "kek_refused" },
        ];
        for (const entry of cases) {
          const before = run.fixture.sql.trace().length;
          const booted = await run.fixture.boot({ schema: run.schema, kek: entry.variant });
          const added = run.fixture.sql.trace().slice(before);
          if (booted.ok) {
            await booted.value.close().catch(() => undefined);
          }
          assert(!booted.ok, "boot(" + entry.variant + ") must refuse", "accepted", "accepted");
          equal(booted.error.code, entry.expected, "boot(" + entry.variant + ") refusal code");
          const touched = added.filter((item) => manifestPattern.test(item.text));
          assert(touched.length === 0, "boot(" + entry.variant + ") queried manifest table", String(touched.length));
        }
      },
    },
    {
      id: "c6.rewrap-online",
      async run(run) {
        await ensureActiveAndMultiple(run);
        const subjectA = await run.boot();
        const subjectB = await run.boot();
        const rotated = await run.fixture.kek.rotate();
        run.recordKekVersion(rotated.version);
        registerKekMaterial(run);

        const held = run.fixture.kek.provider.hold("wrap");
        const rewrapPromise = subjectB.jwks.rewrap();
        try {
          await raceTimeout(held.reached, 5_000);
          // While rewrap is suspended mid-flight: 20 sign() on A and 1 on freshly booted C succeed.
          const probe = probePayload("c6-rewrap-held");
          const subjectC = await run.boot();
          await raceTimeout(
            (async () => {
              for (let i = 0; i < 20; i++) {
                const signed = await subjectA.jwks.sign(probe);
                assert(signed.ok, "sign on A while rewrap held #" + i, signed.ok ? "" : signed.error.code, "refused");
              }
              const signedC = await subjectC.jwks.sign(probe);
              assert(signedC.ok, "sign on fresh C while rewrap held", signedC.ok ? "" : signedC.error.code, "refused");
            })(),
            5_000,
          );
          await run.close(subjectC);
        } finally {
          held.release();
        }
        const rewrapped = await rewrapPromise;
        equal(rewrapped.remaining, 0, "rewrap remaining after release");

        const afterProbe = probePayload("c6-rewrap-after");
        for (let i = 0; i < 20; i++) {
          const signed = await subjectA.jwks.sign(afterProbe);
          assert(signed.ok, "sign on A after rewrap #" + i, signed.ok ? "" : signed.error.code, "refused");
        }
        const subjectD = await run.boot();
        const signedD = await subjectD.jwks.sign(afterProbe);
        assert(signedD.ok, "sign on fresh D after rewrap", signedD.ok ? "" : signedD.error.code, "refused");

        const refs = await subjectD.jwks.envelopeRefs();
        assert(refs.length >= 2, "at least two envelopes after rewrap", String(refs.length));
        for (const item of refs) {
          equal(item.kek.version, rotated.version, "envelope ref updated to rotated version");
        }
        await run.close(subjectA);
        await run.close(subjectB);
        await run.close(subjectD);
      },
    },
    {
      id: "c6.rewrap-resume",
      async run(run) {
        await ensureActiveAndMultiple(run);
        const next = await run.fixture.kek.rotate();
        run.recordKekVersion(next.version);
        registerKekMaterial(run);

        const first = await run.boot();
        const partial = await first.jwks.rewrap({ limit: 1 });
        equal(partial.rewrapped, 1, "rewrap limit=1 rewrapped count");
        assert(partial.remaining >= 1, "rewrap limit=1 remaining >= 1", String(partial.remaining));
        await run.close(first);

        const second = await run.boot();
        const resumed = await second.jwks.rewrap();
        equal(resumed.remaining, 0, "resumed rewrap remaining");
        const noop = await second.jwks.rewrap();
        equal(noop.rewrapped, 0, "subsequent rewrap is a no-op");
        await run.close(second);
      },
    },
    {
      id: "c6.retire-old",
      async run(run) {
        await ensureActiveAndMultiple(run);
        const subject = await run.boot();
        const refs = await subject.jwks.envelopeRefs();
        const activeRef = await run.fixture.kek.provider.activeKeyRef();
        const referencedVersions = new Set(refs.map((item) => item.kek.version));
        const previous: KekRef = { ...activeRef };
        await run.close(subject);

        // Rotate once more, rewrap everything to the new version, then retire every unreferenced version.
        const freshRef = await run.fixture.kek.rotate();
        run.recordKekVersion(freshRef.version);
        registerKekMaterial(run);
        const rewrapper = await run.boot();
        const done = await rewrapper.jwks.rewrap();
        equal(done.remaining, 0, "rewrap before retire-old");
        const nowReferenced = new Set((await rewrapper.jwks.envelopeRefs()).map((item) => item.kek.version));
        await run.close(rewrapper);

        const toRetire = new Set<string>([...referencedVersions, previous.version]);
        for (const version of toRetire) {
          if (nowReferenced.has(version)) continue;
          await run.fixture.kek.retire({ providerId: activeRef.providerId, keyId: activeRef.keyId, version });
        }

        const verifier = await run.boot();
        const published = await verifier.jwks.listPublic();
        const probe = probePayload("c6-retire-old");
        const signed = await verifier.jwks.sign(probe);
        assert(signed.ok, "sign after retiring unreferenced KEK versions", signed.ok ? "" : signed.error.code, "refused");
        const pub = published.find((entry) => entry.kid === signed.value.kid);
        assert(pub !== undefined, "signing kid present in listPublic");
        assert(isSupportedAlg(pub.alg), "supported alg after retire-old", pub.alg, "not-covered");
        equal(signed.value.alg, pub.alg, "signing alg matches published alg after retire-old");
        assert(verifyJws(pub.alg, pub.jwk, probe, signed.value.signature), "signature verifies after retire-old");
        await run.close(verifier);
      },
    },
    {
      id: "c6.independent-recovery",
      async run(run) {
        await ensureActiveAndMultiple(run);
        const subject = await run.boot();
        const published = await subject.jwks.listPublic();
        assert(published.length > 0, "published keys before recovery");
        // Close every subject before calling recover (§5.2 c6.independent-recovery).
        for (const open of run.opened.splice(0, run.opened.length)) await open.close();

        const recovered = await run.fixture.recover({ schema: run.schema });
        assert(recovered.ok, "independent recovery", recovered.ok ? "" : recovered.error.code, "refused");
        for (const entry of published) {
          const match = recovered.value.find((key) => key.kid === entry.kid);
          assert(match !== undefined, "recovered key missing for published kid " + entry.kid);
          assert(isSupportedAlg(entry.alg), "supported alg for recovery", entry.alg, "not-covered");
          const probe = probePayload("c6-recover-" + entry.kid);
          const signature = signJws(entry.alg, match.privateKeyPkcs8, probe);
          assert(verifyJws(entry.alg, entry.jwk, probe, signature), "recovered key verifies against captured JWK");
          run.recordVerifiedKid(entry.kid);
        }
      },
    },
    {
      id: "c6.no-recovery-without-kek",
      async run(run) {
        await ensureActiveAndMultiple(run);
        const subject = await run.boot();
        const refs = await subject.jwks.envelopeRefs();
        const unique = new Map<string, KekRef>();
        for (const item of refs) {
          unique.set(`${item.kek.providerId}\u0000${item.kek.keyId}\u0000${item.kek.version}`, item.kek);
        }
        assert(unique.size > 0, "referenced KEK versions to retire");
        for (const open of run.opened.splice(0, run.opened.length)) await open.close();

        for (const ref of unique.values()) await run.fixture.kek.retire(ref);
        try {
          const recovered = await run.fixture.recover({ schema: run.schema });
          assert(!recovered.ok, "recover without KEK must fail", "accepted", "accepted");
          equal(recovered.error.code, "kek_unavailable", "recover without KEK code");

          const fresh = await run.boot();
          const signed = await fresh.jwks.sign(probePayload("c6-no-kek"));
          assert(!signed.ok, "sign without KEK must fail", "accepted", "accepted");
          equal(signed.error.code, "kek_unavailable", "sign without KEK code");
          await run.close(fresh);
        } finally {
          for (const ref of unique.values()) await run.fixture.kek.restore(ref);
        }

        const restored = await run.fixture.recover({ schema: run.schema });
        assert(restored.ok, "recover after KEK restore", restored.ok ? "" : restored.error.code, "refused");
      },
    },
  ],
};
