import { downloadS5cmd } from "./lab.js";
import { pins } from "./common.js";

/**
 * `lab-recovery-pin`: record the s5cmd release URL and its SHA-256 in `tools/recovery-lab/versions.json` and
 * verify that the recorded asset still resolves. Image digests are never copied here: they are read from
 * `tools/cnpg-lab/versions.json` at run time so the repo keeps one pin file per image.
 */
const recorded = await pins();
const binary = await downloadS5cmd();
console.log(
  JSON.stringify(
    {
      pins: "tools/recovery-lab/versions.json",
      imagesFrom: recorded.imagesFrom,
      s5cmd: { version: recorded.s5cmd.version, url: recorded.s5cmd.url, sha256: recorded.s5cmd.sha256, binary },
      versitygw: recorded.versitygw,
    },
    null,
    2,
  ),
);
