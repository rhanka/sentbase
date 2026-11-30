# L0 capability map v0 — detached signatures

Signed bytes: `L0-CAPABILITY-MAP.md` (draft name r5), SHA-256 `6441c6eb081fda9d41d308adb337c82f26ddacfebe357439a91ace4db44aa4a3` (r4 dd1a7dd3… voided 2026-11-29 22:50: L0-8 licence closure aligned to D-A, engram PR #584 merged 925e1bb9f).
Reviews: Muse Wonder (r3, no P0), Carbon (r4, VALIDABLE, 0 P0 / 0 P1 / 0 P2).

| Party | Date | Bytes SHA-256 | Commitments / reservations |
|---|---|---|---|
| sentbase (conductor) | 2026-11-29 23:42 | 6441c6eb…a4a3 | Owner of the map; pending reconciliation with the sentropic response 702858588b10…d5c1; a byte change voids every signature |
| sentropic (s-conductor) | 2026-11-30 (re-signed r5; r4 signed 2026-11-29 ~22:42, voided) | 6441c6eb…a4a3 (recomputed, identical) | Exports L0-1..L0-6, envelopes SC1/SC2, L0-3 store reception, grants export, gatekeeper and rights in cluster-mesh; no tenancy/secrets/authority move before the joint design (response 702858588b10…d5c1). Reservations lifted by owner decisions 2026-11-30: Q1 A (P1 launched with direct OAuth; RFC 8693 exchange enabled only after its own green SC1 receipt), Q2 B (on revocation cancel and discard; revocation closes output within the tested delay and stops execution; +6 to 12 agent-hours: 2-4 sentropic, 4-8 sentbase). Any byte change voids this signature |
| Engram maintainer (gr-conductor) | 2026-11-29 23:50 | 6441c6eb…a4a3 | Signs L0-7, L0-8, L0-9. Commitments: public ./profile-bundle export with verifyModelPair and checkProfileCompatibility kept; G0 lot 10 delivered in a published G0 release with its licence closure per G0-A:422; pairing proof from cluster-mesh on the same exact release. Reservations: lot 10 not done, depends on DS7 (minimal manifest without ai or @ai-sdk/*), carrier to be confirmed; any engram npm publication requires owner GO; any byte change voids this signature |

Status: **signed by all three parties on the same bytes (6441c6eb…a4a3)**, 2026-11-30.
