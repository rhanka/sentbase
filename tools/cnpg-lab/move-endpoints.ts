import type { SqlEgressPeer } from "@sentropic/sentbase-cloudnative/platform";
import { explicitTarget, runLabKubectl } from "./guard.js";

export const namespace = "lab-moves";
export const sharedNamespace = "pg-shared-lab";
export interface Endpoint {
  host: string;
  peer: SqlEgressPeer;
  db: string;
  owner: string;
  spatial?: boolean;
}
const cluster = (name: string, targetNamespace = namespace) => ({
  host: name + "-rw", peer: { namespace: targetNamespace, podSelector: { "cnpg.io/cluster": name } },
});
const legacy = (host: string) => ({ host, peer: { namespace, podSelector: { app: host } } });
const shared = cluster("shared", sharedNamespace);
const single = cluster("single");
export const sites = {
  alpine: { ...legacy("legacy-alpine"), db: "atlas", owner: "atlas" },
  pg16: { ...cluster("plain"), db: "atlas", owner: "atlas" },
  gis: { ...legacy("legacy-gis"), db: "carto", owner: "carto", spatial: true },
  postgis: { ...cluster("spatial"), db: "carto", owner: "carto", spatial: true },
  pool: { ...shared, db: "moving", owner: "moving" },
  single: { ...single, db: "moving", owner: "moving" },
  reverse: { ...shared, db: "moving_return", owner: "moving" },
  mergeFrom: { ...cluster("merge-source"), db: "merging", owner: "merging" },
  mergeTo: { ...shared, db: "merging", owner: "merging" },
  partial: { ...single, db: "partial", owner: "moving" },
  sibling: { ...shared, db: "sibling", owner: "sibling" },
} satisfies Record<string, Endpoint>;
export function sqlHost({ host, peer }: Endpoint) {
  return "namespace" in peer && peer.namespace !== namespace ? host + "." + peer.namespace + ".svc" : host;
}
export const reader = (e: Endpoint) => e.owner + "_ro";
export const ops = (e: Endpoint) => e.owner + "_ops";
export type Kube = (...args: string[]) => Promise<string>;
export function labKube(args: string[], targetNamespace = namespace): Kube {
  const target = explicitTarget(args);
  return (...cmd) => runLabKubectl(target, ["-n", targetNamespace, ...cmd]);
}
