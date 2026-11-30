import { dnsLabel } from "../contracts/request.js";

export interface ImagePin {
  repository: string;
  tag: string;
  digest: string;
  admission: "standard-python-free" | "d4-admitted-python" | "not-admitted";
  scope?: "lab-only";
}
export interface CatalogDefinition {
  name: string;
  flavor: "standard" | "postgis";
  images: readonly { major: number; repository: string; tag: string }[];
  resourceVersion?: string;
}
function eligible(ledger: readonly ImagePin[], pin: ImagePin, scope: "platform" | "lab") {
  return /^sha256:[a-f0-9]{64}$/.test(pin.digest) &&
    ["standard-python-free", "d4-admitted-python"].includes(pin.admission) &&
    !ledger.some(other => other.digest === pin.digest &&
      (other.admission === "not-admitted" || (scope !== "lab" && other.scope === "lab-only")));
}
function standardFamily(pin: ImagePin) {
  return !pin.repository.endsWith("/postgresql") ||
    (pin.admission === "standard-python-free" && /^(16|17)-standard-/.test(pin.tag));
}
export function approvedJobDigests(ledger: readonly ImagePin[], scope: "platform" | "lab", actor: "tenant" | "operator" = "tenant") {
  return [...new Set(ledger.filter(pin => eligible(ledger, pin, scope) && standardFamily(pin) &&
    (actor === "operator" || !ledger.some(p => p.digest === pin.digest && p.admission === "d4-admitted-python")) &&
    ledger.filter(other => other.repository === pin.repository && other.tag === pin.tag).length === 1)
    .map(pin => pin.digest))].sort();
}
export function admittedImage(ledger: readonly ImagePin[], repository: string, tag: string, scope: "platform" | "lab" = "platform"): string {
  const matches = ledger.filter((image) => image.repository === repository && image.tag === tag);
  const pin = matches[0];
  if (
    matches.length !== 1 ||
    !pin ||
    !eligible(ledger, pin, scope)
  )
    throw new Error("Image digest is missing, ambiguous or not admitted");
  if (!standardFamily(pin))
    throw new Error("Plain PostgreSQL requires a standard Python-free operand");
  return repository + ":" + tag + "@" + pin.digest;
}
export function renderCatalog(catalog: CatalogDefinition, ledger: readonly ImagePin[]) {
  if (
    !dnsLabel.test(catalog.name) ||
    !catalog.images.length ||
    new Set(catalog.images.map((i) => i.major)).size !== catalog.images.length
  )
    throw new Error("Expected a named catalog with one image per major");
  const family = catalog.flavor === "postgis" ? "/postgis" : "/postgresql";
  const images = catalog.images.map(({ major, repository, tag }) => {
    if (![16, 17].includes(major) || !repository.endsWith(family) || !tag.startsWith(major + "-"))
      throw new Error("Catalog image family or major mismatch");
    return { major, image: admittedImage(ledger, repository, tag) };
  });
  return {
    apiVersion: "postgresql.cnpg.io/v1",
    kind: "ClusterImageCatalog",
    metadata: { name: catalog.name },
    spec: { images },
  };
}
