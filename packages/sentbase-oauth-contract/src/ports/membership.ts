/** Host identity and membership (§3.3). Aliases come from the fixture; identifiers from the host. */

import type { Tx } from "./result.js";

export interface WorldSpecV1 {
  runId: string;
  tenants: string[];
  workspaces: Array<{ alias: string; tenant: string }>;
  principals: string[];
  clients: Array<{
    alias: string;
    redirectUri: string;
    auth: "client_secret_basic" | "none";
    secret?: string;
  }>;
}

/** alias → identifier valid in this host (uuid, slug, …). The suite never reads a receipt value. */
export interface WorldIdsV1 {
  tenants: Record<string, string>;
  workspaces: Record<string, string>;
  principals: Record<string, string>;
  clients: Record<string, string>;
}

/** Provisions active accounts with no membership. */
export interface WorldHarness {
  provision(spec: WorldSpecV1): Promise<WorldIdsV1>;
}

export interface MembershipKey {
  principalId: string;
  tenantId: string;
  workspaceId?: string;
}

export interface MembershipFactV1 {
  accountActive: boolean;
  membership: "approved" | "none";
  generation: string;
}

export interface MembershipPortV1 {
  readCurrent(tx: Tx, key: MembershipKey): Promise<MembershipFactV1>;
}

/** Acts on host-owned tables through the host's own code, never through ad-hoc SQL. */
export interface MembershipHarness {
  enrol(key: MembershipKey): Promise<void>;
  /** The normal host path: removes the fact and calls `membership.invalidate`. */
  remove(key: MembershipKey): Promise<void>;
  /** Removes the fact and skips the invalidate call, so only a rotate-time read can refuse. */
  removeFactOnly(key: MembershipKey): Promise<void>;
  setAccountActive(principalId: string, active: boolean): Promise<void>;
}

