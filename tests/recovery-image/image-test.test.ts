import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

// Lot 12 (finding group F, cross review round 1): the image test used to start from a mutable tag, to rename
// the installed binary and put its own digest in the pin, and to swallow exit statuses with `|| true`. It is
// a bash script, so the rules it has to keep are read from its source here, and `make runner-image-test` is the
// gate that runs it. Every assertion below is one of the P1 findings, so removing a property fails a test
// rather than a review.

const script = readFileSync("tools/recovery-image-test.sh", "utf8");
const makefile = readFileSync("Makefile", "utf8");

/** The script without its comments: the header documents what the steps prove, and must never satisfy a rule. */
const code = script
  .split("\n")
  .filter((line) => !/^\s*#/.test(line))
  .join("\n");

/** The body of one shell function, from its `name() {` to the closing `}` of the line that starts in column 0. */
const body = (name: string): string => new RegExp(`^${name}\\(\\) \\{([\\s\\S]*?)^\\}`, "m").exec(code)?.[1] ?? "";

describe("the image test starts from the exact image ID", () => {
  it("requires the ID it was given to be the ID of the image it inspects", () => {
    expect(code).toMatch(/docker image inspect "\$image" --format '\{\{\.Id\}\}'\)" = "\$image"/);
  });

  it("captures the built image ID from the build itself with --iidfile, never by inspecting the tag after", () => {
    expect(makefile).toMatch(/--iidfile "\$\(WORKTREE\)\/tmp\/ci\/runner-image-id"/);
    expect(makefile).not.toMatch(/docker image inspect \$\(RUNNER_IMAGE_TAG\)/);
  });

  it("puts no pre-generated manifest in the build context, because the build generates it from the register", () => {
    // Review round 3, P2: a stale `runner-image-manifest.json` in the context built a runner that refused
    // its own binaries. The context carries the register only; the runtime stage generates the baked
    // manifest from its copy and re-checks it, and the register-derived copy written after the build is
    // the comparison document this test's script checks the baked manifest against.
    expect(makefile).not.toMatch(/runner-image-manifest\.json/);
    expect(makefile).toMatch(/cp tools\/admission\/binaries\.json .*binaries\.verified\.json/);
    expect(makefile).toMatch(/runner-image-inputs\.ts --manifest > "\$\(WORKTREE\)\/\$\(RUNNER_IMAGE_DIGESTS\)"/);
  });

  it("keeps the ID for every container it starts, and never builds a container over the tag", () => {
    // A container started from a tag runs whatever that tag names now; a container started from the ID runs the
    // image the test inspected. Every function that starts a container names the ID, so a step cannot reach the
    // image any other way.
    for (const name of ["image_run", "shell", "node_run"]) {
      expect(body(name), name).toMatch(/run/);
    }
    expect(body("image_run")).toMatch(/"\$image"/);
    expect(body("shell")).toMatch(/"\$image"/);
    expect(body("node_run")).toMatch(/"\$image"/);
    // The one derived image is committed from a container created from the inspected ID (`docker commit`
    // prints the new ID, which is what later steps run), so neither the base nor the derived image is ever
    // run by a mutable tag, and no image is built at all.
    expect(code).toMatch(/docker run -d --network none --entrypoint \/bin\/sh "\$image"/);
    expect(code).toMatch(/derived_image=\$\(docker commit "\$tamper_cid"\)/);
    expect(code).not.toMatch(/docker build/);
    expect(code).toMatch(/"\$derived_image"/);
  });

  it("checks every container option before the image name", () => {
    // `docker run` reads its options up to the image name and everything after as the command, so an option
    // written after the image is silently a command. There are three `docker run` forms: `image_run`, the
    // read-only runner every step but the derivations uses, and the tampering containers, which are writable
    // for their one purpose and removed before their commits are used. Each caller puts its options before
    // the ID — the ID is what ends the option list in each form.
    expect(code.match(/docker run/g)).toHaveLength(3);
    expect(body("image_run")).toMatch(/--read-only --tmpfs \/tmp --network "\$network"/);
    const callers = [...code.matchAll(/^(\S*\(\)).*--entrypoint (\S+) "\$(?:image|derived_image)" ?(.*)$/gm)];
    expect(callers.length).toBeGreaterThanOrEqual(2);
    for (const caller of callers) {
      // The entrypoint is an option, so it precedes the ID; whatever follows the ID is the command's own argument.
      expect(caller[2], caller[0]).toMatch(/^\/usr\/local\/bin\/node$|^\/bin\/sh$/);
    }
    // `shell` and `node_run` are the only two entry points, and both name the ID before the command.
    expect(body("shell")).toMatch(/--entrypoint \/bin\/sh "\$image" -c/);
    expect(body("node_run")).toMatch(/--entrypoint \/usr\/local\/bin\/node "\$image" "\$@"/);
  });

  it("mounts no configuration block, so every binding is the image's own default", () => {
    // The one config the image reads is the one this test wrote: a cluster and a bucket, with no `binaries`
    // block, so the pins in play are the ones the image baked and nothing else.
    const config = /cat > "\$work\/config\.json" <<'JSON'\n([\s\S]*?)\nJSON/.exec(code)?.[1] ?? "";
    expect(config).toMatch(/"transport": "kubectl"/);
    expect(config).not.toMatch(/"binaries"/);
    // The only mounts are step programs and the scratch directory, read-only.
    for (const mount of code.matchAll(/-v "\S+:(\/\w+)(:\w+)?"/g)) {
      expect(mount[2]).toBe(":ro");
    }
  });
});

describe("the image test tampers with the installed binaries themselves", () => {
  it("tests both binaries the image bakes", () => {
    expect(code).toMatch(/for name in s5cmd kubectl/);
  });

  it("replaces the installed binaries in a derived image, leaving the image under test untouched", () => {
    // The tampered executables are copied over the installed paths in a container created from the inspected
    // ID, made root-owned and mode 0555, and committed; the baked manifest that pins the original digests at
    // those paths is never rewritten, and the tampering container is removed before the commit is used.
    expect(code).toMatch(/docker cp "\$work\/derived\/tampered-s5cmd" "\$tamper_cid:\/usr\/local\/bin\/s5cmd"/);
    expect(code).toMatch(/docker cp "\$work\/derived\/tampered-kubectl" "\$tamper_cid:\/usr\/local\/bin\/kubectl"/);
    expect(code).toMatch(/docker exec --user 0:0 "\$tamper_cid" chown 0:0 \/usr\/local\/bin\/s5cmd \/usr\/local\/bin\/kubectl/);
    expect(code).toMatch(/docker exec --user 0:0 "\$tamper_cid" chmod 0555 \/usr\/local\/bin\/s5cmd \/usr\/local\/bin\/kubectl/);
    expect(code).toMatch(/docker rm -f "\$tamper_cid"/);
    expect(code).not.toMatch(/manifest\.json/);
    expect(code).not.toMatch(/--tmpfs "\/scratch/);
  });

  it("asserts the expected digest and the actual digest separately", () => {
    // The pin (from the register), the tampered digest read on the host and the digest read inside the derived
    // container are three independently read values, and the refusal must name the actual and the pin: a
    // comparison of a number with itself cannot pass this, and neither can a step that computed only one.
    expect(code).toMatch(/test "\$expected_actual" != "\$pin"/);
    expect(code).toMatch(/test "\$container_actual" = "\$expected_actual"/);
    expect(code).toMatch(/does not match the pin sha256:\$\{pin\}/);
  });

  it("proves a refused binary never runs", () => {
    // The tampered files are executable scripts that would write a marker in `/tmp` if run. Production `doctor`
    // runs in the same container that then checks for the marker (exit 9, distinct from doctor's own status),
    // so the proof is in the container that could have spawned the refused files, not a later one.
    expect(code).toMatch(/touch \/tmp\/ran-s5cmd/);
    expect(code).toMatch(/touch \/tmp\/ran-kubectl/);
    expect(code).toMatch(/test -e \/tmp\/ran-s5cmd/);
    expect(code).toMatch(/test -e \/tmp\/ran-kubectl/);
    expect(code).toMatch(/a refused binary executed/);
  });

  it("checks the real exit status of the CLI, with no `|| true` anywhere that hides one", () => {
    expect(code).not.toMatch(/\|\|\s*true/);
    expect(code).toMatch(/status=\$\?/);
    expect(code).toMatch(/test "\$status" -ne 0/);
    expect(code).toMatch(/test "\$status" = 3/);
  });
});

describe("the image test proves production mode and manifest integrity", () => {
  it("refuses lab selection under the baked production marker", () => {
    expect(code).toMatch(/stat -c %u:%a \/usr\/local\/lib\/sentbase-recovery\/production\.json/);
    expect(code).toMatch(/SENTBASE_RECOVERY_MODE=lab/);
    expect(code).toMatch(/lab mode is not available in the sentbase runner image/);
    expect(code).toMatch(/test "\$status" != 0/);
  });

  it("refuses a group-writable baked manifest in a derived image, naming path and bit", () => {
    expect(code).toMatch(/chmod 0664 \/usr\/local\/lib\/sentbase-recovery\/baked-digests\.json/);
    expect(code).toMatch(/manifest_image=\$\(docker commit "\$manifest_cid"\)/);
    expect(code).toMatch(/writable by its group/);
    expect(code).toMatch(/test "\$status" = 3/);
  });
});

describe("the image test proves the image contract it stands for", () => {
  it("proves the CA bundle is a real bundle", () => {
    expect(code).toMatch(/BEGIN CERTIFICATE/);
    expect(code).toMatch(/SSL_CERT_FILE/);
  });

  it("proves the image carries no container client it would spawn unbound", () => {
    expect(code).toMatch(/command -v docker/);
  });

  it("writes its report after every step above it returned", () => {
    // A report written before a step ran, or one listing checks the script never performed, states more than the
    // run showed. The report is the last thing the script does, and its checks are the ones written out beside it.
    const writer = code.indexOf("checks:");
    expect(writer).toBeGreaterThan(0);
    for (const check of [
      "identity",
      "installed-digests",
      "baked-manifest",
      "doctor-binds-default-config",
      "refuses-tampered-copies",
      "refused-binary-never-runs",
      "doctor-reports-refusal",
      "refuses-lab-selection",
      "manifest-storage-refused",
      "image-intact",
    ]) {
      expect(code.slice(writer), check).toContain(`"${check}"`);
    }
    for (const anchor of [
      "s5cmd version",
      "kubectl version",
      'BEGIN CERTIFICATE',
      "docker commit",
      "/tmp/ran-s5cmd",
      "production.json",
      "chmod 0664",
    ]) {
      expect(code.indexOf(anchor), anchor).toBeLessThan(writer);
    }
  });
});
