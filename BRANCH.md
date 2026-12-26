# Branch — feat/p2rev-followups (P2 leftovers of PR #160 review)

## Objectif
Corriger deux findings P2 non bloquants de la relecture r1 de #160 (REVIEW-p2follow-r1, APPROVE) :
1. Test `keeps_a_destination_symlink_whose_target_is_already_staged` : ajouter l'assertion « aucun fichier temporaire résiduel » (le chemin replace l'a déjà, le chemin keep ne l'a pas).
2. En-tête de `docs/specs/2026-12-22-raft-enable-11k-design.md` : la ligne Base dit « All file:line references are to that tree » or la ligne mise à jour cite l'arbre `9242187f` — reformuler pour ne plus affirmer à tort, sans toucher aux autres lignes du tableau.

## Hors périmètre
- Aucun changement de comportement du stager ni du checker (findings P2 #2/#3 de la relecture : choix cohérents déjà acceptés).
- Aucun autre fichier.

## Vérification
- `cargo test -p opendb-node --test stage_files_cli` ciblé — **pas avant 19:00 EST** (ordre swarm 25/12), sous `flock tmp/rust-build.lock` + `nice -n 19`, `CARGO_BUILD_JOBS=4`.
- `make check-manifests` vert (doc seul touché côté manifests : aucun impact attendu, à confirmer).

## Branch Scope Boundaries (MANDATORY)

- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `crates/opendb-node/tests/stage_files_cli.rs`
  - `docs/specs/2026-12-22-raft-enable-11k-design.md`
- **Forbidden Paths**:
  - `crates/opendb-consensus/**`
  - `crates/opendb-operator/**`
  - `admission/**`
  - `Cargo.toml`
  - `Cargo.lock`
  - `deploy/**`
  - `tools/**`
  - `.githooks/**`
  - `.github/**`
  - `Makefile`
