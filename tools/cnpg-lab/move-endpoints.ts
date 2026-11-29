import { explicitTarget, runLabKubectl } from "./guard.js";

export const namespace = "lab-moves";
export interface Endpoint {
  host: string;
  db: string;
  owner: string;
  spatial?: boolean;
}
export const sites = {
  alpine: { host: "legacy-alpine", db: "atlas", owner: "atlas" },
  pg16: { host: "plain-rw", db: "atlas", owner: "atlas" },
  gis: { host: "legacy-gis", db: "carto", owner: "carto", spatial: true },
  postgis: { host: "spatial-rw", db: "carto", owner: "carto", spatial: true },
  pool: { host: "shared-rw", db: "moving", owner: "moving" },
  single: { host: "single-rw", db: "moving", owner: "moving" },
  reverse: { host: "shared-rw", db: "moving_return", owner: "moving" },
  mergeFrom: { host: "merge-source-rw", db: "merging", owner: "merging" },
  mergeTo: { host: "shared-rw", db: "merging", owner: "merging" },
  partial: { host: "single-rw", db: "partial", owner: "moving" },
  sibling: { host: "shared-rw", db: "sibling", owner: "sibling" },
} satisfies Record<string, Endpoint>;
export const reader = (e: Endpoint) => e.owner + "_ro";
export const ops = (e: Endpoint) => e.owner + "_ops";
export type Kube = (...args: string[]) => Promise<string>;
export function labKube(args: string[]): Kube {
  const target = explicitTarget(args);
  return (...cmd) => runLabKubectl(target, ["-n", namespace, ...cmd]);
}
