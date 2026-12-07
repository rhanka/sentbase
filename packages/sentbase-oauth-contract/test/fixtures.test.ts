import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { canonicalize } from "../src/support/jcs.js";
import { describe, expect, it } from "vitest";

const root = fileURLToPath(new URL("../", import.meta.url));
const fixtures = join(root, "fixtures", "v1");

function read(name: string): unknown {
  return JSON.parse(readFileSync(join(fixtures, name), "utf8"));
}

/** The digest the design fixes at gate G2: SHA-256 over the JCS of both fixture documents. */
function fixtureDigest() {
  return createHash("sha256")
    .update(canonicalize(read("vectors.json")))
    .update(canonicalize(read("policy.json")))
    .digest("hex");
}

describe("fixtures/v1", () => {
  it("matches its recorded DIGEST", () => {
    const recorded = readFileSync(join(fixtures, "DIGEST"), "utf8").trim();
    expect(/^[0-9a-f]{64}$/.test(recorded), "DIGEST holds one SHA-256 hex value").toBe(true);
    expect(fixtureDigest()).toBe(recorded);
  });

  it("carries the frozen world of the design", () => {
    const vectors = read("vectors.json") as Record<string, unknown>;
    expect(vectors.epoch).toBe("2027-01-01T00:00:00.000Z");
    const world = vectors.world as {
      tenants: string[];
      workspaces: { alias: string; tenant: string }[];
      principals: string[];
      clients: { alias: string; auth: string; redirectUri: string }[];
      scopes: string[];
    };
    expect(world.tenants).toEqual(["t-alpha", "t-beta"]);
    expect(world.workspaces).toEqual([{ alias: "w-a1", tenant: "t-alpha" }]);
    expect(world.principals).toEqual(["u-ada", "u-bob"]);
    expect(world.clients.map((c) => c.alias)).toEqual(["c-web", "c-cli", "c-alt"]);
    expect(world.clients.find((c) => c.alias === "c-web")?.auth).toBe("client_secret_basic");
    expect(world.clients.find((c) => c.alias === "c-cli")?.auth).toBe("none");
    expect(world.clients.find((c) => c.alias === "c-cli")?.redirectUri).toBe(
      world.clients.find((c) => c.alias === "c-alt")?.redirectUri,
    );
    expect(world.scopes).toEqual(["openid", "tasks.read", "tasks.write", "offline_access"]);
  });

  it("carries the PKCE known answer and the fallback KEK", () => {
    const vectors = read("vectors.json") as {
      pkce: { verifier: string; challenge: string; method: string };
      knownFallbackKekBase64: string;
    };
    expect(vectors.pkce).toEqual({
      method: "S256",
      verifier: "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk",
      challenge: "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM",
      usedBy: "c1.redeem-once",
    });
    expect(Buffer.from(vectors.knownFallbackKekBase64, "base64")).toEqual(Buffer.alloc(32));
  });

  it("freezes the policy values, holding the recommended Q2 answers", () => {
    const policy = read("policy.json") as Record<string, unknown>;
    expect(policy.maxAccessTokenTtlSeconds).toBe(3600);
    expect(policy.raceRounds).toBe(50);
    expect(policy.racers).toBe(8);
    expect(policy.checkTimeoutMs).toBe(30000);
    expect(policy.c2RaceLoserPolicy).toBe("revoke-family");
    expect(policy.c3PartialWithdrawal).toBe("revoke-key");
    for (const value of Object.values(policy)) {
      if (typeof value === "number") expect(Number.isInteger(value)).toBe(true);
    }
  });

  it("keeps the JCS canonical form stable across reads", () => {
    expect(canonicalize(read("vectors.json"))).toBe(canonicalize(read("vectors.json")));
  });
});
