// poc-ca Retain storage classes (2026-11-29): the DEFAULT class
// csi-cinder-high-speed-gen2 has reclaimPolicy Delete; only these four Retain.
export const defaultStorageClass = "block-standard";
export const retainStorageClasses: readonly string[] = [
  "block-standard",
  "block-fast",
  "block-standard-xfs",
  "rwx-standard",
];

const storageClassName = /^[a-z0-9](?:[a-z0-9-.]{0,61}[a-z0-9])?$/;
export function validateStorageClassName(name: unknown, allowed: readonly string[] = retainStorageClasses): string {
  if (
    typeof name !== "string" ||
    !storageClassName.test(name) ||
    !allowed.length ||
    !allowed.every((entry) => typeof entry === "string" && storageClassName.test(entry)) ||
    !allowed.includes(name)
  )
    throw new Error("Storage class must be an approved Retain class");
  return name;
}
