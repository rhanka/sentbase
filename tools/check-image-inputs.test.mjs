import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { checkImageInputs } from './check-image-inputs.mjs';

// The gate reads four files of this checkout; every case below mutates one of them and must fail on
// that input alone, so a passing repository can never hide a mutable tag or an unpinned package.
const inputs = () => ({
  dockerfile: readFileSync('Dockerfile.alpine', 'utf8'),
  pins: readFileSync('tools/Dockerfile.pins', 'utf8'),
  makefile: readFileSync('Makefile', 'utf8'),
  toml: readFileSync('rust-toolchain.toml', 'utf8'),
});

test('should accept the committed image inputs', () => {
  assert.match(checkImageInputs(inputs()), /^image-inputs: runtime and toolchain digests pinned/);
});

test('should refuse a nodedev stage that is not pinned by digest', () => {
  const value = inputs();
  const mutable = value.pins.replace(/^FROM ghcr\.io\/rhanka\/base\/node-dev@sha256:[a-f0-9]{64} AS nodedev$/m,
    'FROM ghcr.io/rhanka/base/node-dev:latest AS nodedev');
  assert.notEqual(mutable, value.pins);
  assert.throws(() => checkImageInputs({ ...value, pins: mutable }), /nodedev toolchain must be pinned by digest/);
});

test('should refuse an unpinned Wolfi package on the toolchain image', () => {
  const value = inputs();
  const unpinned = value.makefile.replace(/^TOOLCHAIN_APK := (.*)$/m, 'TOOLCHAIN_APK := $1 glibc');
  assert.notEqual(unpinned, value.makefile);
  assert.throws(() => checkImageInputs({ ...value, makefile: unpinned }),
    /Wolfi package is not pinned to an exact version: glibc$/);
});

test('should refuse a rust-toolchain.toml channel the image does not install', () => {
  const value = inputs();
  const moved = value.toml.replace(/^channel = "stable"$/m, 'channel = "1.101"');
  assert.notEqual(moved, value.toml);
  assert.throws(() => checkImageInputs({ ...value, toml: moved }),
    /channel 1\.101 does not match the image's rust-1\.100/);
});

test('should refuse a component the Wolfi rust package does not provide', () => {
  const value = inputs();
  const extra = value.toml.replace(/^components = .*$/m, 'components = ["clippy", "rustfmt", "miri"]');
  assert.notEqual(extra, value.toml);
  assert.throws(() => checkImageInputs({ ...value, toml: extra }),
    /asks for miri, which the rust-1\.100 package does not provide/);
});

test('should refuse a component the image provides but the files no longer ask for', () => {
  const value = inputs();
  const dropped = value.toml.replace(/^components = .*$/m, 'components = ["clippy"]');
  assert.notEqual(dropped, value.toml);
  assert.throws(() => checkImageInputs({ ...value, toml: dropped }),
    /rust-toolchain\.toml must keep rustfmt/);
});
