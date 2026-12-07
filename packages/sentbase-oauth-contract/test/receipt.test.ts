import {
  buildReceipt,
  CASE_CHECK_IDS,
  CASE_IDS,
  receiptDigest,
  ROUTE_PROBE_IDS,
  verifyReceiptPairV1,
  verifyReceiptV1,
} from "../src/receipt/index.js";
import type { ReceiptDraftV1 } from "../src/receipt/index.js";
import { allCases, sealAndRedact } from "../src/conformance/run.js";
import { SecretRegistry } from "../src/conformance/support/scan.js";
import { describe, expect, it } from "vitest";

const SHA = "a".repeat(40);
const INTEGRITY = "sha512-" + "A".repeat(86) + "==";

function draft(overrides: Partial<ReceiptDraftV1> = {}): ReceiptDraftV1 {
  return {
    suite: { name: "@sentropic/sentbase-oauth-contract", version: "0.1.0", integrity: INTEGRITY, fixtureDigest: "0".repeat(64) },
    library: { name: "@sentropic/oauth-stores", version: "1.2.3", integrity: INTEGRITY },
    upstream: [],
    host: { id: "sentropic-api", repository: "rhanka/sentropic", sha: SHA, dirty: false },
    peers: { node: "22.22.1", pg: { version: "8.20.0", integrity: INTEGRITY }, postgresServer: "16.10" },
    closure: { lockfileSha256: "1".repeat(64), lockfileVersion: 3, licenceVerdictRef: "lot-0.2/closures/1" },
    schema: { names: ["oauth_l03_0123abcd"], migrationHead: "0007_tokens", catalogDigest: "2".repeat(64) },
    policy: {
      accessTokenTtlSeconds: 3600,
      maxAccessTokenTtlSeconds: 3600,
      refreshTtlSeconds: 2592000,
      authCodeTtlSeconds: 60,
      jwksPropagationSeconds: 300,
      verificationSkewSeconds: 60,
      c2RaceLoserPolicy: "revoke-family",
      c3PartialWithdrawal: "revoke-key",
    },
    kek: { providerId: "test-in-process", versionsSeen: ["v1"], recoverySource: "live-schema" },
    cases: CASE_IDS.map((id) => ({
      id,
      result: "pass" as const,
      checks: CASE_CHECK_IDS[id].map((checkId) => ({ id: checkId, result: "pass" as const })),
      durationMs: 3,
    })),
    routeProbes: {
      status: "covered",
      checks: ROUTE_PROBE_IDS.map((id) => ({ id, result: "pass" as const })),
    },
    startedAt: "2027-01-01T00:00:00.000Z",
    finishedAt: "2027-01-01T00:01:00.000Z",
    ...overrides,
  };
}

describe("verifyReceiptV1", () => {
  it("accepts a sealed receipt and checks its digest", () => {
    const receipt = buildReceipt(draft());
    expect(receipt.format).toBe("sentbase.l0-3.receipt/1");
    expect(receipt.sha256).toMatch(/^[0-9a-f]{64}$/);
    expect(verifyReceiptV1(receipt)).toEqual({ ok: true, issues: [] });
    const tampered = { ...receipt, finishedAt: "2027-01-01T00:02:00.000Z" };
    expect(verifyReceiptV1(tampered)).toEqual({ ok: false, issues: ["digest"] });
  });

  it("refuses a non-integer number anywhere in the receipt", () => {
    const receipt = buildReceipt(draft());
    const broken = { ...receipt, policy: { ...receipt.policy, accessTokenTtlSeconds: 3600.5 } };
    expect(verifyReceiptV1(broken).issues).toContain("integer");
  });

  it("refuses unknown result values and unknown inadmissible reasons", () => {
    const receipt = buildReceipt(draft());
    expect(verifyReceiptV1({ ...receipt, cases: [{ id: "C1", result: "skipped", checks: [], durationMs: 1 }, ...receipt.cases.slice(1)] } as never).issues).toContain("vocabulary");
    expect(verifyReceiptV1({ ...receipt, inadmissibleReasons: ["because"] } as never).issues).toContain("vocabulary");
  });

  it("refuses a wrong format and a non-object", () => {
    expect(verifyReceiptV1({ format: "sentbase.l0-3.receipt/2" }).issues).toContain("format");
    expect(verifyReceiptV1(null).ok).toBe(false);
  });

  it("reports prerelease inadmissibility from the suite version", () => {
    const receipt = buildReceipt(draft());
    expect(receipt.admissible).toBe(true);
    expect(receipt.inadmissibleReasons).toEqual([]);
    const pre = buildReceipt(draft({ suite: { ...draft().suite, version: "0.1.0-pre.1" } }));
    expect(pre.inadmissibleReasons).toContain("prerelease-suite");
    expect(pre.admissible).toBe(false);
  });

  it("reports coverage, dirty-tree and redaction inadmissibility", () => {
    const draftA = draft({
      host: { ...draft().host, dirty: true },
      cases: draft().cases.map((c) => (c.id === "C10" ? { ...c, result: "not-covered" as const } : c)),
    });
    const receipt = buildReceipt(draftA, { partialRun: true, redacted: true });
    expect(receipt.admissible).toBe(false);
    expect(receipt.inadmissibleReasons).toContain("dirty-tree");
    expect(receipt.inadmissibleReasons).toContain("not-covered-check");
    expect(receipt.inadmissibleReasons).toContain("partial-run");
    expect(receipt.inadmissibleReasons).toContain("receipt-redacted");
  });

  it("reports workspace-link, missing-integrity and ambiguous-resolution from closure facts", () => {
    const receipt = buildReceipt(draft({ closure: { ...draft().closure, lockfileSha256: "1".repeat(64) } }), {
      workspaceLinks: ["@sentropic/oauth-stores"],
      missingIntegrity: ["@sentropic/sentbase-oauth-contract"],
      ambiguousResolution: ["@sentropic/oauth-stores"],
      unsupportedLockfile: true,
    });
    expect(receipt.admissible).toBe(false);
    for (const reason of ["workspace-link", "missing-integrity", "ambiguous-resolution", "unsupported-lockfile"]) {
      expect(receipt.inadmissibleReasons).toContain(reason);
    }
  });

  it("redacts registered secrets from a draft receipt, marks c10.receipt fail, and seals cleanly", () => {
    const secret = "sbcanary-SECRETVALUE1234567890ABCDEF";
    const registry = new SecretRegistry();
    registry.add("refresh-token", secret);
    const leaked = draft({
      cases: draft().cases.map((c) =>
        c.id === "C2"
          ? {
              ...c,
              result: "fail" as const,
              checks: c.checks.map((ch) =>
                ch.id === "c2.rotate"
                  ? { id: ch.id, result: "fail" as const, code: "assertion" as const, ref: "leaked " + secret }
                  : ch,
              ),
            }
          : c,
      ),
    });
    const sealed = sealAndRedact(leaked, {}, registry);
    expect(JSON.stringify(sealed)).not.toContain(secret);
    expect(sealed.admissible).toBe(false);
    expect(sealed.inadmissibleReasons).toContain("receipt-redacted");
    const c10 = sealed.cases.find((c) => c.id === "C10")!;
    expect(c10.result).toBe("fail");
    expect(c10.checks.find((ch) => ch.id === "c10.receipt")?.result).toBe("fail");
    expect(sealed.cases.find((c) => c.id === "C2")!.checks[0]!.ref).toBe("<redacted>");
    expect(verifyReceiptV1(sealed)).toEqual({ ok: true, issues: [] });
  });
});

describe("verifyReceiptPairV1", () => {
  const sentropic = () => buildReceipt(draft());
  const gateway = () =>
    buildReceipt(
      draft({
        host: { id: "sentbase-gateway", repository: "rhanka/sentbase", sha: SHA, dirty: false },
      }),
    );

  it("accepts the sentropic and sentbase pair", () => {
    const verdict = verifyReceiptPairV1(sentropic(), gateway(), { sentbaseRoutes: "covered" });
    expect(verdict).toEqual({ ok: true, issues: [] });
  });

  it("accepts the sentbase side with N-A routes when the host declares it", () => {
    const na = buildReceipt(draft({ host: { id: "sentbase-gateway", repository: "rhanka/sentbase", sha: SHA, dirty: false }, routeProbes: { status: "N-A", reason: "resource server only" } }));
    expect(verifyReceiptPairV1(sentropic(), na, { sentbaseRoutes: "N-A" }).ok).toBe(true);
    expect(verifyReceiptPairV1(sentropic(), na, { sentbaseRoutes: "covered" }).issues).toContain("routes");
  });

  it("refuses a self-pair", () => {
    expect(verifyReceiptPairV1(sentropic(), sentropic(), { sentbaseRoutes: "covered" }).ok).toBe(false);
  });

  it("refuses two receipts from the same host id", () => {
    const other = buildReceipt(draft({ host: { ...draft().host, repository: "rhanka/other", sha: "b".repeat(40) } }));
    expect(verifyReceiptPairV1(sentropic(), other, { sentbaseRoutes: "covered" }).ok).toBe(false);
  });

  it("refuses two receipts from the same repository even with different host ids", () => {
    const sameRepo = buildReceipt(draft({ host: { id: "sentbase-gateway", repository: "rhanka/sentropic", sha: SHA, dirty: false } }));
    expect(verifyReceiptPairV1(sentropic(), sameRepo, { sentbaseRoutes: "covered" }).issues).toContain("repository");
  });

  it("refuses an inadmissible side and mismatched frozen values", () => {
    const pre = buildReceipt(draft({ suite: { ...draft().suite, version: "0.1.0-pre.1" } }));
    expect(verifyReceiptPairV1(pre, gateway(), { sentbaseRoutes: "covered" }).issues).toContain("admissible");
    const otherPolicy = buildReceipt(
      draft({
        host: { id: "sentbase-gateway", repository: "rhanka/sentbase", sha: SHA, dirty: false },
        policy: { ...draft().policy, c2RaceLoserPolicy: "refuse-only" },
      }),
    );
    expect(verifyReceiptPairV1(sentropic(), otherPolicy, { sentbaseRoutes: "covered" }).issues).toContain("frozen");
  });

  it("refuses a failed case or a failing route probe", () => {
    const failed = buildReceipt(
      draft({
        host: { id: "sentbase-gateway", repository: "rhanka/sentbase", sha: SHA, dirty: false },
        cases: draft().cases.map((c) =>
          c.id === "C4"
            ? {
                ...c,
                result: "fail" as const,
                checks: c.checks.map((ch) => (ch.id === "c4.remove" ? { id: ch.id, result: "fail" as const } : ch)),
              }
            : c,
        ),
      }),
    );
    expect(verifyReceiptPairV1(sentropic(), failed, { sentbaseRoutes: "covered" }).issues).toContain("cases");
    const probe = buildReceipt(
      draft({
        host: { id: "sentbase-gateway", repository: "rhanka/sentbase", sha: SHA, dirty: false },
        routeProbes: {
          status: "covered",
          checks: ROUTE_PROBE_IDS.map((id) => ({ id, result: id === "r1.code-uniform" ? ("fail" as const) : ("pass" as const) })),
        },
      }),
    );
    expect(verifyReceiptPairV1(sentropic(), probe, { sentbaseRoutes: "covered" }).issues).toContain("routes");
  });

  it("refuses sides with an invalid digest", () => {
    const broken = { ...sentropic(), sha256: "0".repeat(64) };
    expect(verifyReceiptPairV1(broken, gateway(), { sentbaseRoutes: "covered" }).issues).toContain("digest");
  });

  it("refuses forged admissible dirty/prerelease/not-covered receipts and empty check lists without throwing", () => {
    const dirty = buildReceipt(draft({ host: { ...draft().host, dirty: true } }));
    const forgedBody = { ...dirty, admissible: true, inadmissibleReasons: [] };
    const forgedDirty = { ...forgedBody, sha256: receiptDigest(forgedBody) };
    expect(verifyReceiptV1(forgedDirty).ok).toBe(false);
    expect(verifyReceiptV1(forgedDirty).issues).toContain("admissible");

    const pre = buildReceipt(draft({ suite: { ...draft().suite, version: "0.1.0-pre.1" } }));
    const forgedPreBody = { ...pre, admissible: true, inadmissibleReasons: [] };
    const forgedPre = { ...forgedPreBody, sha256: receiptDigest(forgedPreBody) };
    expect(verifyReceiptV1(forgedPre).ok).toBe(false);
    expect(verifyReceiptV1(forgedPre).issues).toContain("admissible");

    const emptyCase = draft({
      cases: draft().cases.map((c) => (c.id === "C1" ? { ...c, checks: [] } : c)),
    });
    const emptyReceipt = buildReceipt(emptyCase);
    expect(verifyReceiptV1(emptyReceipt).ok).toBe(false);
    expect(verifyReceiptV1(emptyReceipt).issues).toContain("cases");

    const notCoveredBody = {
      ...buildReceipt(
        draft({
          cases: draft().cases.map((c) =>
            c.id === "C10"
              ? { ...c, result: "not-covered" as const, checks: c.checks.map((ch) => ({ ...ch, result: "not-covered" as const })) }
              : c,
          ),
        }),
      ),
      admissible: true,
      inadmissibleReasons: [],
    };
    const forgedNotCovered = { ...notCoveredBody, sha256: receiptDigest(notCoveredBody) };
    expect(verifyReceiptV1(forgedNotCovered).ok).toBe(false);
    expect(verifyReceiptV1(forgedNotCovered).issues).toContain("admissible");

    const emptyRoutes = buildReceipt(draft({ routeProbes: { status: "covered", checks: [] } }));
    expect(verifyReceiptV1(emptyRoutes).ok).toBe(false);
    expect(verifyReceiptV1(emptyRoutes).issues).toContain("routes");

    const withUndefined = { ...sentropic(), startedAt: undefined };
    expect(() => verifyReceiptV1(withUndefined)).not.toThrow();
    expect(verifyReceiptV1(withUndefined).ok).toBe(false);

    expect(() => verifyReceiptPairV1({}, {}, { sentbaseRoutes: "covered" })).not.toThrow();
    expect(verifyReceiptPairV1({}, {}, { sentbaseRoutes: "covered" }).ok).toBe(false);
  });

  it("matches the frozen CASE_CHECK_IDS set against all conformance case definitions", () => {
    const defs = allCases();
    expect(defs.map((d) => d.id)).toEqual([...CASE_IDS]);
    for (const def of defs) {
      expect(def.checks.map((c) => c.id)).toEqual([...CASE_CHECK_IDS[def.id as keyof typeof CASE_CHECK_IDS]]);
    }
  });
});
