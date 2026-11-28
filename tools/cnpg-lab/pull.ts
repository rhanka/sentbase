import { MissingImage, preflight, run, type ImagePin } from "./common.js";

export async function pullForInventory<T>(
  pin: ImagePin,
  inspect: (ref: string) => Promise<T>,
  keep: boolean,
) {
  const ref = pin.repository + "@" + pin.digest;
  let existing = true;
  try {
    await run("docker", ["image", "inspect", "--format", "{{.Id}}", ref]);
  } catch (error) {
    if (!(error instanceof MissingImage)) throw error;
    existing = false;
  }
  await preflight();
  await run("docker", ["pull", "--quiet", "--platform", "linux/amd64", ref]);
  try {
    return await inspect(ref);
  } finally {
    if (!existing && !keep) await run("docker", ["image", "rm", ref]);
  }
}
