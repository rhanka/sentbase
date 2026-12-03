import { isDigest, namedRef } from "../contracts/outcome.js";
import type { ConditionalObjectChange, KubeWritePort, NamedRef, UidAndVersion } from "../contracts/ports.js";

export interface PolicyInstallation {
  planDigest: string;
  policies: readonly (UidAndVersion & { ref: NamedRef & { kind: "NetworkPolicy" } })[];
}

// Run on the trusted installer side. A conflicted or uncertain write cannot
// produce a receipt. Re-observe and replan if the original preconditions are lost.
export async function installNetworkPolicies(planDigest: string, changes: readonly ConditionalObjectChange[],
  writer: Pick<KubeWritePort, "apply">): Promise<PolicyInstallation> {
  if (!isDigest(planDigest)) throw new Error("Expected an approved plan digest");
  const policies: PolicyInstallation["policies"][number][] = [];
  for (const change of changes) {
    if (change.object.kind !== "NetworkPolicy") continue;
    const ref = { ...namedRef({ ...change.object.metadata, kind: "NetworkPolicy" }), kind: "NetworkPolicy" as const };
    const { uid, resourceVersion, disposition } = await writer.apply(structuredClone(change));
    if (!uid || !resourceVersion || (disposition !== "applied" && disposition !== "unchanged") ||
        (change.expected === "absent" ? disposition !== "applied" : change.expected.uid !== uid))
      throw new Error("Installer did not confirm the conditional NetworkPolicy write");
    policies.push({ ref, uid, resourceVersion });
  }
  return { planDigest, policies };
}
