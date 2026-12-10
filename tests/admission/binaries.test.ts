import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import {
  allArtifactPins,
  readBinaryRegistry,
  rsReferencePatterns,
  type ArtifactPin,
} from "../../tools/admission/pins.js";
import { confirmsPin, pinsToCheck, runBinaryPins } from "../../tools/admission/binary-pins.js";
import {
  binaryBindings,
  checkRegister,
  ruleReasons,
  type BinaryBinding,
  type CheckReport,
} from "../../tools/admission/check.js";
import { buildRegisterSubjects } from "../../tools/admission/register.js";
import {
  evaluateSubjects,
  renderReport,
  renderVerdicts,
  type Policy,
  type Subject,
} from "../../tools/admission/verdicts.js";

// A cross review found rule RS weakened: `tools/admission/binaries.json` was read with a silent
// `continue` per entry, so a missing file, a malformed pin or a binary dropped from the registry
// simply left the subject set, and the release surface could reference a binary the gate never saw.
// The registry now fails closed, and RS refuses a reference to a binary the registry does not pin.

const POLICY: Policy = {
  allow: ["MIT", "Apache-2.0"],
  firstPartyAllow: ["MIT"],
  copyleftFamilies: ["GPL"],
  networkCopyleftFamilies: ["AGPL"],
  sourceAvailableFamilies: ["SSPL"],
  dep5Aliases: {},
  commonLicenceFamilies: {},
  gatedScopes: ["release", "operator-only"],
  operands: [],
  allowedNodeMajors: [24, 26],
  releaseSurface: ["Dockerfile.alpine"],
  exceptionMaxDays: 90,
  exceptionWarnDays: 14,
};

const SHA_A = "a".repeat(64);
// The archive `sha256` and the executable digest are two different files: an entry whose two fields
// are equal claims the archive is the executable, which is exactly the confusion the runner refuses.
const SHA_EXE = "b".repeat(64);
const nowDay = Date.UTC(2026, 11, 8) / 86_400_000;

const ENTRY = {
  id: "s5cmd",
  kind: "native-binary",
  scope: "release",
  version: "v2.3.0",
  url: "https://example.org/s5cmd.tar.gz",
  sha256: SHA_A,
  executableSha256: SHA_EXE,
  license: "MIT",
  checksumSource: "https://example.org/s5cmd_checksums.txt",
  referencePatterns: ["\\bs5cmd\\b"],
};

function registryTree(registry: unknown | string): string {
  const root = mkdtempSync(join(tmpdir(), "sentbase-binaries-"));
  mkdirSync(join(root, "tools/admission"), { recursive: true });
  writeFileSync(
    join(root, "tools/admission/binaries.json"),
    typeof registry === "string" ? registry : JSON.stringify(registry, null, 2),
  );
  return root;
}

const archived = (root: string) => rmSync(root, { recursive: true, force: true });

describe("binary registry: fail closed", () => {
  it("reads a conforming registry", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY] });
    const registry = readBinaryRegistry(root);
    expect(registry.problems).toEqual([]);
    expect(registry.binaries.map((entry) => entry.id)).toEqual(["s5cmd"]);
    archived(root);
  });

  it("reports a missing registry instead of reading it as no binaries", () => {
    const root = mkdtempSync(join(tmpdir(), "sentbase-binaries-"));
    const registry = readBinaryRegistry(root);
    expect(registry.problems).toContain("missing:tools/admission/binaries.json");
    expect(registry.binaries).toEqual([]);
    archived(root);
  });

  it("reports malformed JSON", () => {
    const root = registryTree('{ "binaries": [');
    expect(readBinaryRegistry(root).problems).toContain("invalid-json:tools/admission/binaries.json");
    archived(root);
  });

  it("refuses a non-object document and a missing binaries array", () => {
    const arrayRoot = registryTree([ENTRY]);
    expect(readBinaryRegistry(arrayRoot).problems).toContain("registry:not-object");
    archived(arrayRoot);
    const noList = registryTree({ platform: "linux/amd64" });
    expect(readBinaryRegistry(noList).problems).toContain("registry:binaries");
    archived(noList);
  });

  it("refuses a pin without url, id, sha256, or reference patterns", () => {
    const cases: [Record<string, unknown>, string][] = [
      [{ ...ENTRY, url: undefined }, "entry:s5cmd:url"],
      [{ ...ENTRY, url: "" }, "entry:s5cmd:url"],
      [{ ...ENTRY, sha256: undefined }, "entry:s5cmd:sha256"],
      [{ ...ENTRY, sha256: "deadbeef" }, "entry:s5cmd:sha256"],
      [{ ...ENTRY, id: "" }, "entry:0:id"],
      [{ ...ENTRY, referencePatterns: [] }, "entry:s5cmd:referencePatterns"],
      [{ ...ENTRY, referencePatterns: ["("] }, "entry:s5cmd:referencePatterns"],
    ];
    for (const [entry, problem] of cases) {
      const root = registryTree({ platform: "linux/amd64", binaries: [entry] });
      expect(readBinaryRegistry(root).problems).toContain(problem);
      archived(root);
    }
  });

  it("refuses a checksum source, version and licence that are absent", () => {
    for (const [field, problem] of [
      ["checksumSource", "entry:s5cmd:checksumSource"],
      ["version", "entry:s5cmd:version"],
      ["license", "entry:s5cmd:license"],
    ] as const) {
      const root = registryTree({ platform: "linux/amd64", binaries: [{ ...ENTRY, [field]: "" }] });
      expect(readBinaryRegistry(root).problems).toContain(problem);
      archived(root);
    }
  });

  it("refuses a scope outside the registry's admitted scopes", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [{ ...ENTRY, scope: "candidate" }] });
    expect(readBinaryRegistry(root).problems).toContain("entry:s5cmd:scope");
    archived(root);
  });

  it("refuses a duplicate id, so one binary cannot shadow another", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY, { ...ENTRY, sha256: "c".repeat(64) }] });
    expect(readBinaryRegistry(root).problems).toContain("entry:s5cmd:duplicate-id");
    archived(root);
  });

  // The runner image bakes each binary and binds the *executable* digest before every spawn, so the
  // register has to publish that digest next to the release artefact's. An entry that omitted it, or
  // that repeated the archive digest there, would let the build and the binding disagree on the bytes.
  it("reads the executable digest next to the release digest", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY] });
    expect(readBinaryRegistry(root).binaries[0]).toMatchObject({ sha256: SHA_A, executableSha256: SHA_EXE });
    archived(root);
  });

  it("refuses an entry without an executable digest, or with a malformed one", () => {
    // Both digests are read in one normal form, so a `sha256:` prefix or upper case is a spelling, not a
    // problem: what a register must not do is leave the field out or put a non-digest there.
    for (const value of [undefined, "", "deadbeef", `sha256:${SHA_EXE.toUpperCase()}z`]) {
      const root = registryTree({ platform: "linux/amd64", binaries: [{ ...ENTRY, executableSha256: value }] });
      expect(readBinaryRegistry(root).problems).toContain("entry:s5cmd:executableSha256");
      archived(root);
    }
  });

  it("normalizes both digests, so the same digest spelled two ways is one value", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [{ ...ENTRY, sha256: SHA_A.toUpperCase(), executableSha256: `sha256:${SHA_EXE}` }] });
    const registry = readBinaryRegistry(root);
    expect(registry.problems).toEqual([]);
    expect(registry.binaries[0]).toMatchObject({ sha256: SHA_A, executableSha256: SHA_EXE });
    archived(root);
  });

  it("requires one digest for a bare executable and two for an archive", () => {
    // A bare artefact is its own executable: a register that records two digests for it describes two files
    // and pins neither.
    const bare = { ...ENTRY, id: "kubectl", url: "https://example.org/kubectl", sha256: SHA_A, executableSha256: SHA_EXE };
    const bareRoot = registryTree({ platform: "linux/amd64", binaries: [bare] });
    expect(readBinaryRegistry(bareRoot).problems).toContain("entry:kubectl:executableSha256-differs-sha256");
    archived(bareRoot);
    // The archive's own digest covers the wrapper, never the file inside it.
    const archiveRoot = registryTree({ platform: "linux/amd64", binaries: [{ ...ENTRY, executableSha256: `sha256:${SHA_A}` }] });
    expect(readBinaryRegistry(archiveRoot).problems).toContain("entry:s5cmd:executableSha256-equals-sha256");
    archived(archiveRoot);
  });

  it("refuses an entry whose executable digest is its archive digest", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [{ ...ENTRY, executableSha256: SHA_A }] });
    expect(readBinaryRegistry(root).problems).toContain("entry:s5cmd:executableSha256-equals-sha256");
    archived(root);
  });

  it("records the executable digests of the committed register", () => {
    // Recorded once, from the release artefacts themselves (the archive for s5cmd, the bare binary
    // for kubectl); the runner image build and the binding both read these two values.
    const registry = readBinaryRegistry(process.cwd());
    expect(registry.problems).toEqual([]);
    expect(registry.binaries.map((entry) => [entry.id, entry.executableSha256])).toEqual([
      ["s5cmd", "672299fea8941281702bd52a4e51c330a4e39c1540f4bdfc3b4e737823ac2878"],
      ["kubectl", "9a1b55af2795b25dd288dbef62387db9b5530087ab918d28c6ad067f2e3cb07c"],
    ]);
  });
});

describe("rule RS: referenced binaries", () => {
  const surface = (content: string) => new Map([["Dockerfile.alpine", content]]);
  // A binding is what the register resolves — never what a registry entry declares (review round 3,
  // P0) — so these fixtures state only the id and patterns a registry file carries, and the
  // resolution from the registry is tested below.
  const resolved = (binaries: { id: string; referencePatterns: string[] }[], overrides: Record<string, unknown> = {}) =>
    rsReferencePatterns(binaries).map((entry) => ({
      ...entry,
      resolved: true as const,
      scope: "release",
      verdict: "conforming" as const,
      expires: null,
      ...overrides,
    }));
  const context = (binaries: { id: string; referencePatterns: string[] }[]) => ({
    policy: POLICY,
    allowedDigests: new Set([SHA_A]),
    nonAdmittedReferences: [] as string[],
    candidates: [] as { id: string; referencePatterns: string[] }[],
    binaryReferences: resolved(binaries),
    nowDay,
  });

  it("accepts a referenced binary that the registry pins", () => {
    const reasons = ruleReasons(surface("COPY --from=build /out/s5cmd /usr/local/bin/s5cmd"), context([ENTRY]));
    expect(reasons).toEqual([]);
  });

  // Review round 4, P0: dropping `REQUIRED_BINARIES` made detection depend on the registry's own
  // contents, so a binary the release surface names but the registry forgot was never examined —
  // only a pinned entry was. The required binaries are listed independently again, and one the
  // registry does not pin is refused wherever the surface names it, whether the registry is empty
  // or merely holds other entries.
  it("refuses a required binary the registry does not pin", () => {
    const reasons = ruleReasons(
      surface("RUN curl -o /bin/s5cmd https://example.org/s5cmd\nRUN install /tmp/kubectl /usr/local/bin/kubectl"),
      context([ENTRY]),
    );
    expect(reasons).toEqual(["referenced-unadmitted:kubectl:missing-registration"]);
  });

  it("refuses every required binary the surface names when the registry is empty", () => {
    const reasons = ruleReasons(
      surface("RUN curl -o /bin/s5cmd https://example.org/s5cmd\nRUN install /tmp/kubectl /usr/local/bin/kubectl"),
      context([]),
    );
    expect(reasons).toEqual([
      "referenced-unadmitted:kubectl:missing-registration",
      "referenced-unadmitted:s5cmd:missing-registration",
    ]);
  });

  it("does not refuse a required binary the surface never names", () => {
    // The registry pins `s5cmd` alone here; `kubectl` is required but unregistered, and this file
    // never mentions it, so there is nothing to refuse.
    expect(ruleReasons(surface("COPY --from=build /out/s5cmd /usr/local/bin/s5cmd"), context([ENTRY]))).toEqual([]);
  });

  it("refuses a required binary the registry dropped even under a caller-supplied id list", () => {
    // `CheckInput.binaryReferences` is what the caller declared; the required list is the rule's own
    // and cannot be narrowed by it.
    const reasons = ruleReasons(surface("RUN install /tmp/kubectl /usr/local/bin/kubectl"), {
      ...context([]),
      binaryReferences: [],
    });
    expect(reasons).toEqual(["referenced-unadmitted:kubectl:missing-registration"]);
  });

  // Review round 4, P0: an unresolved binary could escape through its own registered patterns — a
  // file that matches \b[kK]kubectl\b was refused only because that pattern also happens to catch
  // the whole-word name, so a pattern written wider (or narrower) than the id decided whether the
  // reference was examined at all. A refused binary is now examined twice, independently: by its name
  // (whole word and embedded in a longer identifier, case-insensitively) and by each pattern the
  // registry declares, matched anywhere in the file.
  //
  // Review round 5, P0 and P1: the pattern search used to ask for a match spanning the whole file,
  // and the fixtures of these tests spelled the id, so name detection alone passed them. The fixtures
  // below declare synthetic aliases that name neither binary, inside a larger body of ordinary code:
  // only an independent pattern-existence check detects them.
  const ALIAS_ENTRY = { id: "s5cmd", referencePatterns: ["\\bobjsync\\b"] };
  const ALIAS_BODY = [
    "import { spawn } from \"node:child_process\";",
    "",
    "// The tenant bucket upload goes through the operator's sync shim.",
    "export function upload(bucket: string, key: string) {",
    "  return spawn(\"objsync\", [`s3://${bucket}/${key}`, \"/var/tmp/out\"]);",
    "}",
    "",
  ].join("\n");

  it("refuses an unresolved binary whose pattern reaches an alias without the id anywhere", () => {
    // Neither the id nor the other required binary appears in this file: the alias is the only
    // reference, and it is the registry's own pattern that states it.
    const reasons = ruleReasons(surface(ALIAS_BODY), {
      ...context([]),
      binaryReferences: [
        { id: "s5cmd", referencePatterns: ALIAS_ENTRY.referencePatterns, resolved: false, scope: "lab-only", refused: "no-registered-artifact", expires: null },
      ],
    });
    expect(reasons).toEqual(["referenced-unadmitted:s5cmd:no-registered-artifact"]);
  });

  it("refuses an unresolved binary whose pattern is wider than the id it stands for", () => {
    // A second alias, registered on its own: the id `kctl` appears nowhere, and only the registered
    // pattern ties the file to the unresolved binary. Detection is by the pattern, not by a name.
    const reasons = ruleReasons(surface("const wrapper = transferShim.run(args);\n"), {
      ...context([]),
      binaryReferences: [
        { id: "kctl", referencePatterns: ["\\btransferShim\\b"], resolved: false, scope: "lab-only", refused: "no-registered-artifact", expires: null },
      ],
    });
    expect(reasons).toEqual(["referenced-unadmitted:kctl:no-registered-artifact"]);
  });

  it("refuses an unresolved binary whose pattern reaches an alias inside a larger file", () => {
    // The alias sits in the middle of a normal unit of code, so a pattern test that had to span the
    // whole file would miss it: the reference is real, and the file is refused.
    const reasons = ruleReasons(surface(ALIAS_BODY), {
      ...context([]),
      binaryReferences: [
        { id: "s5cmd", referencePatterns: ALIAS_ENTRY.referencePatterns, resolved: false, scope: "lab-only", refused: "no-registered-artifact", expires: null },
      ],
    });
    expect(reasons).toEqual(["referenced-unadmitted:s5cmd:no-registered-artifact"]);
  });

  it("accepts an alias inside a larger file once the binary is admitted", () => {
    // Same file, same pattern, resolved binding: the alias is a reference the register admits, so the
    // file passes. Detection never depended on the whole file being one match.
    expect(ruleReasons(surface(ALIAS_BODY), {
      ...context([]),
      binaryReferences: [
        { id: "s5cmd", referencePatterns: ALIAS_ENTRY.referencePatterns, resolved: true, scope: "release", verdict: "conforming", expires: null },
      ],
    })).toEqual([]);
  });

  it("still refuses an unresolved binary whose patterns match nothing, when the file names it", () => {
    // The two searches are independent: a pattern that reaches nothing does not switch detection off.
    const reasons = ruleReasons(surface("RUN install /out/s5cmd /usr/local/bin/s5cmd"), {
      ...context([]),
      binaryReferences: [
        {
          id: "s5cmd",
          referencePatterns: ["s5cmdShadow"],
          resolved: false,
          scope: "lab-only",
          refused: "no-registered-artifact",
          expires: null,
        },
      ],
    });
    expect(reasons).toEqual(["referenced-unadmitted:s5cmd:no-registered-artifact"]);
  });

  it("refuses each unresolved binary the surface names, by its own reason", () => {
    // Both bindings failed to resolve, and the surface names both: each fails on its own, so a file
    // cannot ride on the other's clearance (review round 3, P1: one covered occurrence is not a
    // verdict for the file).
    const reasons = ruleReasons(
      surface("RUN curl -o /bin/s5cmd https://example.org/s5cmd\nRUN install /tmp/kubectl /usr/local/bin/kubectl"),
      {
        ...context([]),
        binaryReferences: [
          {
            id: "s5cmd",
            referencePatterns: ["\\bs5cmd\\b"],
            resolved: false,
            scope: "lab-only",
            refused: "no-registered-artifact",
            expires: null,
          },
          {
            id: "kubectl",
            referencePatterns: ["\\b[kK]ubectl\\b"],
            resolved: false,
            scope: "lab-only",
            refused: "no-registered-artifact",
            expires: null,
          },
        ],
      },
    );
    expect(reasons).toEqual([
      "referenced-unadmitted:kubectl:no-registered-artifact",
      "referenced-unadmitted:s5cmd:no-registered-artifact",
    ]);
  });

  it("collects the reference patterns of the registry entries", () => {
    expect(rsReferencePatterns([ENTRY])).toEqual([{ id: "s5cmd", referencePatterns: ["\\bs5cmd\\b"] }]);
  });

  it("refuses a binary whose registry identity names no admitted release subject", () => {
    // Review round 3, P0: the rule must never read a caller's admission. The binding below is the one
    // `binaryBindings` produces for an entry whose pin resolved to no row: it carries no verdict at
    // all, and the surface naming the binary fails, whatever a registry entry might have claimed.
    const unresolved: BinaryBinding = {
      id: "s5cmd",
      resolved: false,
      referencePatterns: ["\\bs5cmd\\b"],
      scope: "lab-only",
      refused: "no-registered-artifact",
      expires: null,
    };
    const reasons = ruleReasons(surface("RUN install /out/s5cmd /usr/local/bin/s5cmd"), {
      ...context([]),
      binaryReferences: [unresolved],
    });
    expect(reasons).toContain("referenced-unadmitted:s5cmd:no-registered-artifact");
  });
});

// A second cross review found RS still satisfied by a registry pin alone: `binaryReferences` carried
// the ids and patterns but never their scope or the verdict of the subject the pin produced, so an
// entry re-scoped to `lab-only`, or one whose subject is blocked, still cleared the surface, and the
// patterns were copied without ever being evaluated. RS now requires each referenced binary to
// resolve to an *eligible* (`release`) subject whose verdict is admitted (`conforming`, or
// `exception-received` under a live exception). The fixtures below state that resolution as
// `binaryBindings` produces it; how it is produced from the register is tested separately.
describe("rule RS: a referenced binary needs an admitted release subject", () => {
  const surface = (content: string) => new Map([["Dockerfile.alpine", content]]);
  const SHA_B = "b".repeat(64);
  const REFERENCE = "RUN install /out/s5cmd /usr/local/bin/s5cmd";

  /** One resolved binding: the scope and verdict of the subject the pin produced. */
  const binding = (overrides: Record<string, unknown> = {}): BinaryBinding =>
    ({
      id: "s5cmd",
      resolved: true,
      scope: "release",
      referencePatterns: ["\\bs5cmd\\b"],
      verdict: "conforming",
      expires: null,
      ...overrides,
    }) as BinaryBinding;

  const context = (bindings: BinaryBinding[]) => ({
    policy: POLICY,
    allowedDigests: new Set([SHA_A, SHA_B]),
    nonAdmittedReferences: [] as string[],
    candidates: [] as { id: string; referencePatterns: string[] }[],
    binaryReferences: bindings,
    nowDay,
  });

  it("accepts a binary whose release subject is conforming", () => {
    expect(ruleReasons(surface(REFERENCE), context([binding()]))).toEqual([]);
  });

  it("accepts a binary whose release subject is exception-received under a live exception", () => {
    const live = binding({ verdict: "exception-received", expires: "2027-03-08" });
    expect(ruleReasons(surface(REFERENCE), context([live]))).toEqual([]);
  });

  it("refuses a binary the registry pins only as lab-only", () => {
    // The pin exists, its subject is `conforming`, but it was moved out of the release scope: the
    // release surface still names it, so admitting it here would ship an unscanned binary.
    const reasons = ruleReasons(surface(REFERENCE), context([binding({ scope: "lab-only" })]));
    expect(reasons).toContain("referenced-unadmitted:s5cmd:lab-only");
  });

  it("refuses a binary whose release subject is blocked", () => {
    const reasons = ruleReasons(surface(REFERENCE), context([binding({ verdict: "blocked" })]));
    expect(reasons).toContain("referenced-unadmitted:s5cmd:blocked");
  });

  it("refuses a binary whose exception lapsed", () => {
    const reasons = ruleReasons(surface(REFERENCE), context([
      binding({ verdict: "exception-received", expires: null }),
    ]));
    expect(reasons).toContain("referenced-unadmitted:s5cmd:exception-received");
  });

  it("detects an embedded identifier the whole-word pattern never reaches", () => {
    // Review round 4, P1: the previous version of this test claimed `\b[kK]ubectl\b` *covered* the
    // identifier `guardKubectlCommand`, which it never does — `\b` cannot match between `guard` and
    // `Kubectl`, so the reference was not covered, it was simply not detected. The two things are
    // separated here. First, detection: a file whose only reference is the identifier, under a
    // registry pattern that reaches nothing, is refused whatever the pattern says.
    const identifier = "export function guardKubectlCommand(args) {}\n";
    expect(ruleReasons(surface(identifier), context([
      binding({ id: "kubectl", referencePatterns: ["kubectlShadow"] }),
    ]))).toEqual(["referenced-unadmitted:kubectl:reference-pattern"]);
    // Then coverage, one pattern per spelling the pattern can take. The word-bounded pattern misses
    // the identifier, so the file is refused; a case-only pattern reaches the inner `Kubectl` but not
    // the identifier it sits in, so the whole span is uncovered; the identifier-spanning pattern is
    // the only one that encloses it, and with it the same file is admitted.
    for (const pattern of ["\\b[kK]ubectl\\b", "(?i)kubectl"]) {
      expect(ruleReasons(surface(identifier), context([binding({ id: "kubectl", referencePatterns: [pattern] })]))
        , `pattern ${pattern} does not cover the identifier`).toEqual([
        "referenced-unadmitted:kubectl:reference-pattern",
      ]);
    }
    expect(ruleReasons(surface(identifier), context([
      binding({ id: "kubectl", referencePatterns: ["(?i)[A-Za-z0-9_$]*kubectl[A-Za-z0-9_$]*"] }),
    ]))).toEqual([]);
    // The same file with both spellings is admitted by the spanning pattern and refused by the
    // word-bounded one, so the difference is coverage and not detection: both files are examined.
    const both = "export function guardKubectlCommand(args) {}\nconst guarded = \"Kubectl\";\n";
    expect(ruleReasons(surface(both), context([
      binding({ id: "kubectl", referencePatterns: ["(?i)[A-Za-z0-9_$]*kubectl[A-Za-z0-9_$]*"] }),
    ]))).toEqual([]);
    expect(ruleReasons(surface(both), context([
      binding({ id: "kubectl", referencePatterns: ["\\b[kK]ubectl\\b"] }),
    ]))).toEqual(["referenced-unadmitted:kubectl:reference-pattern"]);
  });

  it("refuses a file when one of two occurrences escapes the patterns", () => {
    // The registry pattern reaches `kubectlCommand` but not the quoted `Kubectl` below it, so the
    // file is half-evaluated: RS refuses it instead of clearing it on the covered spelling.
    const reasons = ruleReasons(
      surface("export function guardKubectlCommand(args) {}\nconst guarded = \"Kubectl\";\n"),
      context([binding({ id: "kubectl", referencePatterns: ["(?i)[a-z0-9_$]*kubectlCommand"] })]),
    );
    expect(reasons).toContain("referenced-unadmitted:kubectl:reference-pattern");
  });

  it("refuses a pattern that covers only a prefix of the occurrence", () => {
    // Review round 4, P1: coverage used to test the start offset alone, so a pattern that matched
    // `kube` accepted the reference `kubectl` — the identifier was never reached. The whole span is
    // validated now: a match that starts inside or at the occurrence and stops before its end covers
    // nothing.
    for (const pattern of ["kube", "(?i)kube", "[A-Za-z0-9_$]*kube"]) {
      const reasons = ruleReasons(surface("RUN install /out/kubectl /usr/local/bin\n"), context([
        binding({ id: "kubectl", referencePatterns: [pattern] }),
      ]));
      expect(reasons, `pattern ${pattern} covers only a prefix`).toEqual([
        "referenced-unadmitted:kubectl:reference-pattern",
      ]);
    }
    // A match that starts before the occurrence but ends inside it covers nothing either.
    const reasons = ruleReasons(surface("RUN install /out/kubectl /usr/local/bin\n"), context([
      binding({ id: "kubectl", referencePatterns: ["install /out/kube"] }),
    ]));
    expect(reasons).toEqual(["referenced-unadmitted:kubectl:reference-pattern"]);
    // The same file with a pattern that encloses the whole occurrence is admitted.
    expect(ruleReasons(surface("RUN install /out/kubectl /usr/local/bin\n"), context([
      binding({ id: "kubectl", referencePatterns: ["(?i)[a-z0-9_$]*kubectl"] }),
    ]))).toEqual([]);
  });

  it("accepts a file whose every occurrence the patterns cover", () => {
    // Two occurrences, one pattern: the whole-word name and the identifier it is embedded in. The
    // identifier is not a whole word, so `\b[kK]ubectl\b` covers only one of the two references and
    // is refused by the test above; a pattern has to enclose both spans to admit the file.
    const reasons = ruleReasons(
      surface("export function guardKubectlCommand(args) {}\nconst guarded = \"Kubectl\";\n"),
      context([binding({ id: "kubectl", referencePatterns: ["(?i)\\w*kubectl\\w*"] })]),
    );
    expect(reasons).toEqual([]);
  });

  it("refuses a registry binary the register resolves to no subject", () => {
    // An empty binding set leaves the reference unexamined, so this file must come from a binding
    // that failed to resolve — the P0 case, one level down: no verdict exists, so the surface fails.
    const reasons = ruleReasons(surface(REFERENCE), {
      ...context([]),
      binaryReferences: [
        {
          id: "s5cmd",
          referencePatterns: ["\\bs5cmd\\b"],
          resolved: false,
          scope: "lab-only",
          refused: "no-registered-artifact",
          expires: null,
        },
      ],
    });
    expect(reasons).toEqual(["referenced-unadmitted:s5cmd:no-registered-artifact"]);
  });
});

// Review round 3, P0: `binaryBindings` kept a caller-supplied `conforming` verdict whenever the pin
// resolved to no artifact row, so a registry entry was admitted by its own declaration. These tests
// drive the real resolution — registry file → pin → artifact evidence → subject → row — through
// `checkRegister`; only the registry and the committed artifact evidence vary.
describe("rule RS: a binary is admitted only through its registered artifact", () => {
  const SHA = "7".repeat(64);
  const URL = "https://example.org/s5cmd_2.3.0_Linux-64bit.tar.gz";
  const ENTRY = {
    id: "s5cmd",
    kind: "native-binary",
    scope: "release",
    version: "v2.3.0",
    url: URL,
    sha256: SHA,
    executableSha256: "8".repeat(64),
    license: "MIT",
    checksumSource: "https://example.org/s5cmd_checksums.txt",
    referencePatterns: ["\\bs5cmd\\b"],
  };
  const REFERENCE = "RUN install /out/s5cmd /usr/local/bin/s5cmd\n";

  /** The artifact evidence the scanner writes for a pinned binary: the pin, by digest and by URL. */
  const evidence = () => ({
    sha256: SHA,
    urls: [URL],
    byteLength: 1,
    kind: "binary",
    referencedImages: [],
    scanner: { version: 2 },
  });

  /** A register tree holding one binary registry and its artifact evidence (`null`: none). */
  function tree(options: { evidence?: unknown } = {}): string {
    const root = mkdtempSync(join(tmpdir(), "sentbase-rs-"));
    mkdirSync(join(root, "tools/admission"), { recursive: true });
    mkdirSync(join(root, "tools/cnpg-lab"), { recursive: true });
    mkdirSync(join(root, "admission/evidence/artifacts"), { recursive: true });
    mkdirSync(join(root, "admission/evidence/images"), { recursive: true });
    mkdirSync(join(root, "admission/sbom"), { recursive: true });
    writeFileSync(join(root, "tools/cnpg-lab/versions.json"), JSON.stringify({}));
    writeFileSync(join(root, "package.json"), JSON.stringify({ license: "MIT" }));
    writeFileSync(join(root, "Dockerfile.alpine"), REFERENCE);
    writeFileSync(join(root, "admission/sbom/npm.cdx.json"), JSON.stringify({ components: [] }));
    writeFileSync(join(root, "admission/sbom/cargo.cdx.json"), JSON.stringify({ components: [] }));
    writeFileSync(
      join(root, "tools/admission/binaries.json"),
      JSON.stringify({ platform: "linux/amd64", binaries: [ENTRY] }, null, 2),
    );
    const artifact = options.evidence === undefined ? evidence() : options.evidence;
    if (artifact !== null) {
      writeFileSync(join(root, "admission/evidence/artifacts", `${SHA}.json`), JSON.stringify(artifact, null, 2));
    }
    return root;
  }

  interface Registration {
    root: string;
    subjects: Subject[];
    artifactPins: ArtifactPin[];
    entries: { id: string; referencePatterns: string[] }[];
  }

  /**
   * The register as the CLI builds it, minus everything this test does not exercise: the tree's own
   * artifact subjects (with the rows they produce) and the binary registry entries. The
   * `Dockerfile.alpine` subject is dropped so rule 7's gate does not restate the RS failure, and the
   * ruled evidence maps are cleared so the gate reports RS alone.
   */
  const register = (root: string): Registration => {
    const artifactPins = allArtifactPins(root);
    const subjects = buildRegisterSubjects(root, POLICY).filter((item) => item.kind !== "dockerfile");
    return { root, subjects, artifactPins, entries: rsReferencePatterns(readBinaryRegistry(root).binaries) };
  };

  /** The gate as the CLI runs it: `checkRegister` resolves the registry binding itself. */
  function gate(at: Registration): CheckReport {
    const rows = evaluateSubjects(at.subjects, POLICY, [], nowDay);
    return checkRegister({
      policy: POLICY,
      subjects: at.subjects,
      verdictsText: renderVerdicts(POLICY, rows),
      reportText: renderReport(rows),
      evidence: new Map<string, unknown>(),
      artifacts: new Map<string, unknown>(),
      artifactPins: at.artifactPins,
      decisions: [],
      schemaDrift: [],
      nowDay,
      inputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      committedInputSha256: { npm: "a".repeat(64), cargo: "b".repeat(64) },
      files: new Map([["Dockerfile.alpine", REFERENCE]]),
      referenceBlocked: [],
      candidates: [],
      binaryReferences: at.entries,
    });
  }

  const rows = (at: Registration) => evaluateSubjects(at.subjects, POLICY, [], nowDay);
  const bind = (at: Registration) => binaryBindings(at.entries, rows(at), at.artifactPins, []);

  it("admits a binary whose pin resolves to its own registered artifact row", () => {
    const at = register(tree());
    expect(bind(at)).toEqual([
      { id: "s5cmd", referencePatterns: ["\\bs5cmd\\b"], resolved: true, scope: "release", verdict: "conforming", expires: null },
    ]);
    expect(gate(at).failures).toEqual([]);
    rmSync(at.root, { recursive: true, force: true });
  });

  it("refuses a binary whose pin resolves to no artifact row, whatever the registry declares", () => {
    // No artifact evidence at all: the registry still claims `scope: release`, which must never
    // become an admission — the surface names the binary, and nothing registered admits it.
    const at = register(tree({ evidence: null }));
    expect(bind(at)).toEqual([
      { id: "s5cmd", referencePatterns: ["\\bs5cmd\\b"], resolved: false, scope: "lab-only", expires: null, refused: "no-registered-artifact" },
    ]);
    expect(gate(at).failures).toContain("referenced-unadmitted:s5cmd:no-registered-artifact");
    rmSync(at.root, { recursive: true, force: true });
  });

  it("refuses a binary whose evidence does not match its pin", () => {
    // The evidence exists but names another URL: it matches no pin, the subject is `no-evidence`,
    // and there is no row to resolve to.
    const at = register(tree({ evidence: { ...evidence(), urls: ["https://example.org/other.tar.gz"] } }));
    // The evidence exists but `artifactEvidenceMatchesPin` refuses it, so the subject is
    // `no-evidence` and its row is `blocked`: the surface reference resolves to no admitted row.
    expect(rows(at).find((row) => row.kind === "artifact")!.verdict).toBe("blocked");
    expect(bind(at)[0]!.resolved).toBe(false);
    expect(gate(at).failures).toContain("referenced-unadmitted:s5cmd:no-registered-artifact");
    rmSync(at.root, { recursive: true, force: true });
  });
});


describe("binary pin provenance", () => {
  const SHA = "de0fdbfa3aceae55e069ba81a0fc17b2026567637603734a387b2fca06c299b4";
  const URL = "https://example.org/s5cmd_2.3.0_Linux-64bit.tar.gz";
  // The registry's own checksum source for that download URL: the release's checksum file.
  const CHECKSUMS = "https://example.org/s5cmd_checksums.txt";
  it("confirms a pin the publisher's checksum file lists", () => {
    const text = [
      "8c1e0e2a9d3aa1b5a0c2ea69dce7f8ce58d0dd0f2d0b5e0b6a6b0f6d0c2a7f11  s5cmd_2.3.0_Linux-arm64.tar.gz",
      `${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`,
    ].join("\n");
    expect(confirmsPin(text, SHA, URL, CHECKSUMS)).toBe(true);
    // A `sha256:` prefix and a different case are the same digest.
    expect(confirmsPin(text, `sha256:${SHA.toUpperCase()}`, URL, CHECKSUMS)).toBe(true);
  });

  it("refuses a checksum that belongs to another artefact of the same release", () => {
    // A second cross review found `confirmsPin` ignoring filenames, so an ARM64 line confirmed an
    // AMD64 pin. The checksum now has to name the artefact the download URL points at.
    const arm64 = "8c1e0e2a9d3aa1b5a0c2ea69dce7f8ce58d0dd0f2d0b5e0b6a6b0f6d0c2a7f11  s5cmd_2.3.0_Linux-arm64.tar.gz\n";
    expect(confirmsPin(`${SHA}  s5cmd_2.3.0_Linux-arm64.tar.gz`, SHA, URL, CHECKSUMS)).toBe(false);
    expect(confirmsPin(arm64, SHA, URL, CHECKSUMS)).toBe(false);
    // The matching line is confirmed, and nothing else.
    expect(confirmsPin(`${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`, SHA, URL, CHECKSUMS)).toBe(true);
    expect(confirmsPin(`${SHA}  ./s5cmd_2.3.0_Linux-64bit.tar.gz`, SHA, URL, CHECKSUMS)).toBe(true);
  });

  it("reads kubectl's single-digest file only for its own URL", () => {
    // `dl.k8s.io` publishes `<hex>` alone, with no filename, so the document carries no evidence of
    // which artefact it describes. It is accepted only when the recorded checksum source is the one
    // the publisher serves for that exact download URL — `<download URL>.sha256` — which is what ties
    // the digest to the AMD64 binary rather than to whichever artefact it was copied from.
    const kubectl = "https://dl.k8s.io/release/v1.37.3/bin/linux/amd64/kubectl";
    const amd64 = `${SHA}\n`;
    const ownSource = `${kubectl}.sha256`;
    expect(confirmsPin(amd64, SHA, kubectl, ownSource)).toBe(true);
    // The same digest published for another artefact does not confirm the AMD64 pin: its checksum
    // source is `kubectl.sha256`, and the ARM64 URL's is not.
    expect(confirmsPin(amd64, SHA, "https://dl.k8s.io/release/v1.37.3/bin/linux/arm64/kubectl", ownSource)).toBe(false);
    // Nor does a source that is only the release directory's, or one naming another file.
    expect(confirmsPin(amd64, SHA, kubectl, "https://dl.k8s.io/release/v1.37.3/bin/linux/amd64/")).toBe(false);
    expect(confirmsPin(amd64, SHA, kubectl, "https://dl.k8s.io/release/v1.37.3/bin/linux/arm64/kubectl.sha256")).toBe(false);
    // A single-digest document cannot confirm a pin whose URL names an archive: no filename, no match.
    expect(confirmsPin(amd64, SHA, URL, ownSource)).toBe(false);
    // Anything beyond one digest in a filename-less document is not a single-digest document.
    expect(confirmsPin(`${SHA}\n${"f".repeat(64)}\n`, SHA, kubectl, ownSource)).toBe(false);
  });

  it("refuses a checksum file that does not publish the recorded digest", () => {
    const other = "0".repeat(64);
    for (const text of [
      `${other}  s5cmd_2.3.0_Linux-64bit.tar.gz`,
      `${SHA}abc  s5cmd_2.3.0_Linux-64bit.tar.gz`,
      `# ${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`,
      `s5cmd_2.3.0_Linux-64bit.tar.gz  ${SHA}`,
      "",
    ]) {
      expect(confirmsPin(text, SHA, URL, CHECKSUMS)).toBe(false);
    }
  });

  it("refuses a malformed pin rather than matching anything", () => {
    expect(confirmsPin(`${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`, "not-a-digest", URL, CHECKSUMS)).toBe(false);
    expect(confirmsPin(`${SHA}  s5cmd_2.3.0_Linux-64bit.tar.gz`, "", URL, CHECKSUMS)).toBe(false);
  });

  it("resolves the checksum source of every registry entry", () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY] });
    expect(pinsToCheck(root)).toEqual([{
      id: "s5cmd",
      sha256: SHA_A,
      executableSha256: SHA_EXE,
      checksumSource: "https://example.org/s5cmd_checksums.txt",
      url: "https://example.org/s5cmd.tar.gz",
    }]);
    archived(root);
  });

  // The archive check is not the executable check. `s5cmd` ships a `.tar.gz` whose digest covers the
  // wrapper; the runner executes the file inside it. The publisher's checksum file names the archive
  // only (no per-file line for the executable inside it), so this step confirms the archive digest,
  // bound to its filename; the executable digest is derived from that verified archive and checked
  // against the extracted file by the image build and the lab pin.
  it("confirms the archive digest the publisher names, without a per-file executable line", async () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY] });
    const requested: string[] = [];
    const result = await runBinaryPins({ root, fetcher: async (url: string) => {
      requested.push(url);
      return {
        ok: true,
        status: 200,
        text: async () => `${SHA_A}  s5cmd.tar.gz\n`,
      };
    } });
    expect(result.exitCode).toBe(0);
    expect(result.confirmed).toBe(1);
    expect(requested).toEqual(["https://example.org/s5cmd_checksums.txt"]);
    archived(root);
  });

  it("refuses a checksum source that does not publish the archive digest for its filename", async () => {
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY] });
    const result = await runBinaryPins({ root, fetcher: async () => ({
      ok: true,
      status: 200,
      text: async () => `${SHA_EXE}  s5cmd.tar.gz\n`,
    }) });
    expect(result.exitCode).toBe(1);
    expect(result.confirmed).toBe(0);
    expect(result.errors.join(" ")).toContain(`does not publish ${SHA_A} for s5cmd.tar.gz`);
    archived(root);
  });

  it("confirms a bare artefact whose executable digest is its own digest", async () => {
    // `kubectl` is published as a bare binary: one artefact, one digest, and the executable digest is
    // that same value. The publisher's document names `kubectl` once.
    const kubectl = { ...ENTRY, id: "kubectl", url: "https://example.org/kubectl", sha256: SHA_EXE, executableSha256: SHA_EXE };
    const root = registryTree({ platform: "linux/amd64", binaries: [kubectl] });
    const result = await runBinaryPins({ root, fetcher: async () => ({
      ok: true,
      status: 200,
      text: async () => `${SHA_EXE}  kubectl\n`,
    }) });
    expect(result.exitCode).toBe(0);
    expect(result.confirmed).toBe(1);
    archived(root);
  });

  // A second cross review found the pin step silently verified the readable half of a broken
  // registry: `pinsToCheck` dropped validation problems, so one malformed entry and one valid entry
  // reported `1/1 pins confirmed`. Any registry problem now fails the step before the first fetch.
  it("fails on any registry problem before performing a network call", async () => {
    const malformed = { ...ENTRY, id: "kubectl", sha256: "deadbeef" };
    const root = registryTree({ platform: "linux/amd64", binaries: [ENTRY, malformed] });
    expect(() => pinsToCheck(root)).toThrow(/entry:kubectl:sha256/);
    // The check itself refuses the run rather than shrinking it, and reaches no network.
    const calls: string[] = [];
    const result = await runBinaryPins({ root, fetcher: async (url: string) => {
      calls.push(url);
      return { ok: true, status: 200, text: async () => `${SHA_A}  s5cmd.tar.gz\n` };
    } });
    expect(result.exitCode).toBe(1);
    expect(calls).toEqual([]);
    expect(result.errors.join(" ")).toContain("entry:kubectl:sha256");
    archived(root);
  });
});
