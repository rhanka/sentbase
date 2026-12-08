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
  // Tenant PostgreSQL operands are exactly `18-standard-trixie` until CNPG admits 19 (owner decision
  // of 2026-12-08, "18 maintenant, 1.31 dès stable"): no 19 tag, no 16/17 tag, and no `18-<other>`
  // tag of the same repository may pass.
  return !pin.repository.endsWith("/postgresql") ||
    (pin.admission === "standard-python-free" && pin.tag === "18-standard-trixie");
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
export function renderCatalog(
  catalog: CatalogDefinition,
  ledger: readonly ImagePin[],
  actor: "tenant" | "operator" = "tenant",
) {
  if (
    !dnsLabel.test(catalog.name) ||
    !catalog.images.length ||
    new Set(catalog.images.map((i) => i.major)).size !== catalog.images.length
  )
    throw new Error("Expected a named catalog with one image per major");
  // The PostGIS operand is operator-only (EX-20261208-03): the tenant path never renders it. Only an
  // explicit operator call may build the `postgis` catalog.
  if (catalog.flavor === "postgis" && actor !== "operator")
    throw new Error("The PostGIS catalog is operator-only and cannot be rendered for a tenant");
  const family = catalog.flavor === "postgis" ? "/postgis" : "/postgresql";
  // Tenant PostgreSQL operands are 18 only until the operator admits 19 (owner decision of 2026-12-08,
  // "18 maintenant, 1.31 dès stable") and carry their own major in the tag (`18-standard-trixie`). The
  // PostGIS operand family stays on its single operator pin, whose tag carries the PostgreSQL major of
  // its base image (`16-3.4` is PostGIS 3.4 on PostgreSQL 16), not the catalog major a tenant requests.
  const majors = catalog.flavor === "postgis" ? [16] : [18];
  const images = catalog.images.map(({ major, repository, tag }) => {
    const tagMatchesMajor = catalog.flavor === "postgis" || tag.startsWith(major + "-");
    if (!majors.includes(major) || !repository.endsWith(family) || !tagMatchesMajor)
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
