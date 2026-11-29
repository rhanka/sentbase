import { execFile } from "node:child_process";
import { access, cp, mkdir, mkdtemp, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import ts from "typescript";
import { expect, it } from "vitest";
import * as platform from "@sentropic/opendb-cloudnative/platform";
import * as tenant from "@sentropic/opendb-cloudnative/tenant";
import * as contracts from "@sentropic/opendb-cloudnative/contracts";
import { createGatekeeperService } from "../src/platform/index.js";
import { createTenantOpsRunner } from "../src/tenant/index.js";
import { validateDatabaseRequest } from "../src/contracts/index.js";

const root = fileURLToPath(new URL("../../../", import.meta.url));
const workspace = join(root, "packages/opendb-cloudnative");
const run = promisify(execFile);

it("resolves all workspace entrypoints to the development sources", () => {
  expect(platform.createGatekeeperService).toBe(createGatekeeperService);
  expect(tenant.createTenantOpsRunner).toBe(createTenantOpsRunner);
  expect(contracts.validateDatabaseRequest).toBe(validateDatabaseRequest);
});

it("builds from an empty dist and imports and typechecks the dist-only consumer package", async () => {
  const directory = await mkdtemp(join(tmpdir(), "opendb-package-"));
  const build = join(directory, "build/packages/opendb-cloudnative");
  const consumer = join(directory, "consumer");
  const installed = join(consumer, "node_modules/@sentropic/opendb-cloudnative");
  try {
    await mkdir(build, { recursive: true });
    await mkdir(installed, { recursive: true });
    await cp(join(root, "tsconfig.json"), join(directory, "build/tsconfig.json"));
    await symlink(join(root, "node_modules"), join(directory, "build/node_modules"), "dir");
    for (const entry of ["src", "package.json", "tsconfig.json"])
      await cp(join(workspace, entry), join(build, entry), { recursive: true });
    await run("npm", ["run", "build"], { cwd: build });
    const pkg = JSON.parse(await readFile(join(build, "package.json"), "utf8"));
    expect(pkg).toMatchObject({ version: "0.1.0", private: false, files: ["dist"], scripts: { prepack: "npm run build" } });
    for (const entry of ["package.json", ...pkg.files])
      await cp(join(build, entry), join(installed, entry), { recursive: true });
    await symlink(join(root, "node_modules/yaml"), join(consumer, "node_modules/yaml"), "dir");

    const api = { platform, tenant, contracts };
    const probe = join(consumer, "consumer.mts");
    await writeFile(probe, Object.keys(api).map(part =>
      'export * as ' + part + ' from "@sentropic/opendb-cloudnative/' + part + '";').join("\n"));
    const options = { strict: true, noEmit: true, module: ts.ModuleKind.NodeNext, types: [] };
    for (const part of Object.keys(api)) {
      const name = pkg.name + "/" + part;
      const declaration = join(installed, "dist", part, "index.d.ts");
      expect(ts.resolveModuleName(name, probe, options, ts.sys, undefined, undefined, ts.ModuleKind.ESNext)
        .resolvedModule?.resolvedFileName).toBe(declaration);
      await access(declaration + ".map");
      const { stdout } = await run(process.execPath, ["--input-type=module", "--eval",
        'const name = process.argv[1]; console.log(JSON.stringify([import.meta.resolve(name), Object.keys(await import(name)).sort()]))', name],
        { cwd: consumer, env: { ...process.env, NODE_OPTIONS: "" } });
      const [url, exports] = JSON.parse(stdout);
      expect(fileURLToPath(url)).toBe(join(installed, "dist", part, "index.js"));
      expect(exports).toEqual(Object.keys(api[part as keyof typeof api]).sort());
    }
    const diagnostics = ts.getPreEmitDiagnostics(ts.createProgram([probe], options));
    expect(diagnostics.map(d => ts.flattenDiagnosticMessageText(d.messageText, "\n"))).toEqual([]);
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
});
