# CNPG phase 0 lab, step 1

The registry returned 33 references to 31 distinct linux/amd64 manifests. Docker export measurements cover 31 distinct digests. All images are third-party. Under option B, each digest requires inventory and review for admission. Authored images must be Python-free.

## Release inputs

| Artifact | Release | SHA-256 |
|---|---|---|
| CNPG manifest | [v1.30.2](https://github.com/cloudnative-pg/cloudnative-pg/releases/download/v1.30.2/cnpg-1.30.2.yaml) | `ea4cc355b394e10661d30c6b409cefb19029dd973bccb76b1ed8c789985bc68c` |
| Barman plugin manifest | [v0.16.0](https://github.com/cloudnative-pg/plugin-barman-cloud/releases/download/v0.16.0/manifest.yaml) | `aee614683892dd4b44ff9f7afaca55254f1c28de17abbaa0552bf2e1228f7155` |
| k3d Linux AMD64 binary | [v5.9.0](https://github.com/k3d-io/k3d/releases/download/v5.9.0/k3d-linux-amd64) | `06d8f25bc3a971c4eb29e0ff08429b180402db0f4dec838c9eac427e296800a0` |

The verified k3d executable is installed at `~/.local/bin/k3d`. Kubernetes 1.32 is in the **tested, unsupported** column for CNPG 1.30.x. Upstream lists 1.34, 1.35 and 1.36 as supported. The latest stable K3s 1.32 tag found was `v1.32.13-k3s1`. [Release matrix, lines 90–92](https://github.com/cloudnative-pg/cloudnative-pg/blob/v1.30.2/docs/src/supported_releases.md#L90-L92) · [k3d release checksums](https://github.com/k3d-io/k3d/releases/download/v5.9.0/checksums.txt)

## Pinned images and filesystem inventory

`cnpg/` denotes `ghcr.io/cloudnative-pg/`. Tags on the same row resolve to the same manifest. MB counts uncompressed regular-file payload bytes in the merged export. Package counts come from installed dpkg or apk records. A dash means the export has no recognized package database. Running `npm run lab:cnpg:inventory` produces the full inventory JSON locally, including package lists and executable paths. [Full registry references](../../tools/cnpg-lab/versions.json)

| Image and tags | Manifest SHA-256 | Python interpreter and paths | barman | barman-cloud-* | wal-g | MB | Packages |
|---|---|---|---|---|---|---:|---:|
| `cnpg/cloudnative-pg:1.30.2` | `7172ea6acc90b0af204e513ee7b5f05fb04a44dcf96a8666655de88511758d7f` | no | no | no | no | 131.5 | 6 |
| `cnpg/plugin-barman-cloud:v0.16.0` | `44860fd00b3d294bf501c059dc2832822485aa26c2d5a29c31572ff765869000` | no | no | no | no | 106.3 | — |
| `cnpg/plugin-barman-cloud-sidecar:v0.16.0` | `bfe9ea224a26134086e4bc5af46600ad5f6fb8c1efe3bd82e711b7e9300cf595` | yes · `/usr/bin/python`, `/usr/bin/python3`, `/usr/bin/python3.13`, `/venv/bin/python`, `/venv/bin/python3`, `/venv/bin/python3.13` | yes | yes | no | 267.5 | 38 |
| `k3d-io/k3d-tools:5.9.0` | `f18c1e21aba123fe6ff315c514a0feffc005f587aa3db773e89489c2118842dd` | no | no | no | no | 22.8 | 20 |
| `postgres:16-alpine` | `9d9e487c1bd6413c52ccb3c02f46c8e37fa1e1d1a32a84519eb4e68d0ad1da30` | no | no | no | no | 294.3 | 45 |
| `postgres:17-alpine` | `e80acae3f1109e8e4533618b594918936f2858c63afc7204c4773148a673add8` | no | no | no | no | 297.2 | 45 |
| `postgis/postgis:16-3.4` | `44126d872ac91993766c341e369c539e8196614321765d36a6f1bab0419a5fa5` | no | no | no | no | 600.5 | 229 |
| `rancher/k3s:v1.32.13-k3s1` | `aedc150919a1f31779d0df489b1c0040f449b8e4eb74d8fa2d21ab21e3a1f637` | no | no | no | no | 237.6 | — |
| `cnpg/postgresql:16, 16-system-bullseye` | `921eb6964990c3468b1899b9188cc1d5c8a0417edf2b95ea37d85e9358a894f3` | yes · `/usr/bin/python3`, `/usr/bin/python3.9` | yes | yes | no | 742.7 | 168 |
| `cnpg/postgresql:16-bookworm` | `cf778a18840539472b8bb6fa85e54c09d7c5b19a0b14a2d1274c792ad9a46c2d` | yes · `/usr/bin/python3`, `/usr/bin/python3.11` | yes | yes | no | 639.8 | 170 |
| `cnpg/postgresql:16-bullseye` | `b2607dcf7287df68d64c28a6b61e8bec051548bd10ad6dbf97962f1e86562eba` | yes · `/usr/bin/python3`, `/usr/bin/python3.9` | yes | yes | no | 596.9 | 172 |
| `cnpg/postgresql:16-minimal-bookworm` | `c1c89abfdc3792dd6554083a938da6f4582297d66522d78c26067bae1e63e676` | no | no | no | no | 410.0 | 154 |
| `cnpg/postgresql:16-minimal-bullseye` | `d4303bad04d4568477ca1894424a72c746f041ee730eb3feaa6b34639fb49e17` | no | no | no | no | 383.3 | 146 |
| `cnpg/postgresql:16-minimal-trixie` | `b7c9b7de6860434251cc6d4d3fe8105872c252eabcaf8a77c48a72ba4d383f64` | no | no | no | no | 423.3 | 144 |
| `cnpg/postgresql:16-standard-bookworm` | `4577273813bbdf95469abe27c31e4894af506e22b0e4e2dc49f85afe42b9749e` | no | no | no | no | 637.6 | 158 |
| `cnpg/postgresql:16-standard-bullseye` | `3795cc409ad775ad0ebe4b6068ab118faf6e84578414d0d38ec1c1a1d7d61db5` | no | no | no | no | 605.2 | 150 |
| `cnpg/postgresql:16-standard-trixie` | `29d173bc84f5522171f6254b41b8c11d33e218ac073daec7c0d93694b01bbb02` | no | no | no | no | 660.1 | 148 |
| `cnpg/postgresql:16-system-bookworm` | `92e19e497f74cb3930937a4bb760e1a6e3a5616775ce273159801b21f6d6ceef` | yes · `/usr/bin/python3`, `/usr/bin/python3.11` | yes | yes | no | 782.6 | 171 |
| `cnpg/postgresql:16-system-trixie` | `ceafdf393fb35bd1440163bfcaddd10804843972eeb6753486d4b88c27073c45` | yes · `/usr/bin/python3`, `/usr/bin/python3.13` | yes | yes | no | 804.0 | 158 |
| `cnpg/postgresql:17, 17-system-bullseye` | `3751df220f3dd3a01c07b532336a6ba63138cea302b9c2fea335de5ef375b1dc` | yes · `/usr/bin/python3`, `/usr/bin/python3.9` | yes | yes | no | 744.6 | 168 |
| `cnpg/postgresql:17-bookworm` | `527ce594cf4233baf58ab6845168cd2d01a8f90a434ed538ca3983c07779770d` | yes · `/usr/bin/python3`, `/usr/bin/python3.11` | yes | yes | no | 642.3 | 170 |
| `cnpg/postgresql:17-bullseye` | `e6dd48683234f2b957ca2a18da4fd99e2a39a0534ac33fd2ee77e1ff7732270b` | yes · `/usr/bin/python3`, `/usr/bin/python3.9` | yes | yes | no | 599.5 | 172 |
| `cnpg/postgresql:17-minimal-bookworm` | `e097e8cada8e54ffe2d7912e864ad969d660e229b0961b60a061670be431be91` | no | no | no | no | 411.7 | 154 |
| `cnpg/postgresql:17-minimal-bullseye` | `b37e8b5d6577f222b5017ac30f887992eb60123655f37bbffa5a8371467a564b` | no | no | no | no | 385.2 | 146 |
| `cnpg/postgresql:17-minimal-trixie` | `912370b0998ec2ba0c452d7d87e4bb790fb0cdeb6486afbaa2ec21f81c28ed0f` | no | no | no | no | 425.0 | 144 |
| `cnpg/postgresql:17-standard-bookworm` | `20a12401a13f3a5089e28e686989c074a614b912f9d1df1fe771aa39fc82b353` | no | no | no | no | 639.3 | 158 |
| `cnpg/postgresql:17-standard-bullseye` | `f0f3084531db85bbd7ce750412221c40f432f806321d877f4384773a91c8ec73` | no | no | no | no | 607.1 | 150 |
| `cnpg/postgresql:17-standard-trixie` | `484fc36d3aa7f0d689217d93cf38110669b5de5f52721e8c39610bb94da1a190` | no | no | no | no | 661.8 | 148 |
| `cnpg/postgresql:17-system-bookworm` | `dea5493a17675793990835d2c6875ff52b5413f0e4187f9e8cb6c15f34eb1f7e` | yes · `/usr/bin/python3`, `/usr/bin/python3.11` | yes | yes | no | 784.3 | 171 |
| `cnpg/postgresql:17-system-trixie` | `aeef35bdd142a683fa6c81216b2721ecde4e836a0f77a23f7d61d5cf305d6312` | yes · `/usr/bin/python3`, `/usr/bin/python3.13` | yes | yes | no | 805.7 | 158 |
| `cnpg/postgis:16-3.4` | `b614fe4561c4447efd066a64ef19b4dc0d89435f4bd5b02c5569417191875006` | yes · `/usr/bin/python3`, `/usr/bin/python3.9` | yes | yes | no | 743.5 | 250 |

## Local run

Twelve distinct digests contain both Python and Barman cloud executables. All PG16/17 minimal and standard variants lack both. The plugin sidecar contains Python 3.13 and nine Barman cloud commands under `/venv/bin`. Both PostGIS sources contain package `postgresql-16-postgis-3` version `3.4.3+dfsg-2.pgdg110+1`. No export contained `wal-g`.

After a native pull timed out, a temporary loopback registry served digest-verified upstream content to Docker. The inventory command uses native Docker pulls. Docker created stopped containers and streamed their exports. At most two image operations ran concurrently. No temporary registry references remained. The pre-existing legacy PostGIS tag was preserved.

| Free bytes | Before first inventory attempt | After inventory and cluster checks |
|---|---:|---:|
| Docker filesystem | 64,530,481,152 | 65,560,539,136 |
| Workspace | 64,532,578,304 | 65,560,539,136 |

**Cluster start blocked.** The verified k3d v5.9.0 binary rejected the required native `--kubeconfig` flag. Its CLI also lacks `--context`. `lab:cnpg:up` exited 1 before creation. `status` and `down` both found zero containers for `opendb-cnpg-lab`. No Kubernetes request ran. The bootstrap kubeconfig server URL `https://127.0.0.1:16443` had SHA-256 `d40a9dd7d8dc06954bde67491e6f5eeaad5d546a76a7d541cf0298e74316c824`. This identifies the configured endpoint. Node list, PVC counts and teardown of a running cluster remain `unverified`. [k3d v5.9.0 global flags](https://github.com/k3d-io/k3d/blob/v5.9.0/cmd/root.go#L90-L95)

`npm run check:ts` and `npm run check:no-python` passed. Vitest passed all 12 lab tests. A second pin run produced byte-identical JSON. No npm dependencies were added.

Step 2 needs a decision on enforcing k3d targeting in the wrapper, then a live three-node run, digest review, DNS and storage provisioning, operator/CRD readiness, placement and isolation evidence. The current create arguments disable Traefik, local storage and ServiceLB. CoreDNS and metrics-server remain enabled and their bundled images are outside the lab image ledger. [Create arguments](../../tools/cnpg-lab/k3d.ts)
