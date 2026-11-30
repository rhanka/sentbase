# Macro-plan sentbase après D1–D4

**Révision r3 du 29 novembre 2026 · dossier lakehouse r3.**

La première livraison utile est la **reprise sur le PostgreSQL déjà en service**. Avec le seul `pg_dump` nocturne, un tenant peut perdre jusqu'à 24 heures de données. sentbase peut construire et tester l'outillage du lot 1.0 dès maintenant sur données synthétiques. Avant la première archive réelle, le lot 0.2 doit avoir qualifié le mécanisme de protection chez le fournisseur concerné. Chaque tenant active ensuite la reprise sur son parc et en conserve le reçu. (Dossier lakehouse r3, §§10 et 11.4.)

## 1. Décisions acquises et état au 29 novembre

| Sujet | Décision et conséquence |
|---|---|
| D1-D · plan chaud | Procéder par paliers sur CloudNativePG (CNPG). L'activation du lot 1.0 sur PostgreSQL simple peut précéder l'installation de l'opérateur. |
| D2-A · analytique | Un worker DuckDB isolé par tenant. Le SQL libre exige un droit analytique au niveau du tenant, à définir dans cluster-mesh. Un principal de workspace ne peut pas exercer ce droit. Les requêtes compilées et les vues graphe sur DuckDB appliquent les prédicats de lecture de cluster-mesh avec le contexte vérifié par la passerelle. Sans droit analytique, seules les requêtes compilées sont admises. |
| D3-D · tables S3 | DuckLake, avec une zone et une clé S3 par tenant. Le catalogue réside dans une base distincte du cluster CNPG du tenant et se restaure au même instant que la source. La sortie prévue passe par conversion ou changement d'hôte du catalogue. |
| D4-A · modèles et droits | Engram porte le modèle natif et sa gouvernance. cluster-mesh est l'autorité des droits. sentbase compile les tables, les routes et les politiques de sécurité. Le tenant applique les migrations. |
| D-A · licences | Le code de sentbase reste sous MIT. L’amendement du 29 novembre admet MIT, Apache-2.0, BSD, ISC, CC0 ou la licence PostgreSQL dans la fermeture transitive de production. Copyleft et licences source-available sont refusés. Dans les profils PostgreSQL de L0-3 et L0-10, `pg@8.22.0 → pgpass@1.0.5 → split2@4.2.0` relève désormais de la règle standard pour ISC. Le lot 0.2 vérifie encore chaque composant par digest. Les images contenant Python déjà admises au titre de D4 restent réservées à l’opérateur. La fermeture minimale d’Engram reste limitée à MIT, Apache-2.0 ou CC0. |
| Dépôt et identité | Les paquets `@sentropic/sentbase-*` sont portés dans `rhanka/sentbase`. Les nouveaux commits utilisent `Fabien Antoine <fabien.antoine@m4x.org>`. L'historique déjà publié est conservé. Les branches CNPG d'opendb qui n'avaient pas été poussées sont à reprendre dans sentbase. |
| Code de plateforme | sentbase porte `@sentropic/sentbase-cloudnative` (exports `/platform`, `/tenant`, `/contracts`), puis `@sentropic/sentbase-tenancy`, `-secrets` et `-authority`. k8s exploite ces briques. Le contrôle d'accès et l'octroi des droits restent dans cluster-mesh chez sentropic. |

Les lettres D1–D4 laissent ouverts le classement du plugin d'archivage, l'admission éventuelle de WAL-G et les onze désaccords de travail à réexaminer à leurs jalons. Le dossier lakehouse r3 porte encore la mention « Incomplet » pour sa validation finale. (Décisions D1–D4 du 21 novembre 2026 et décisions CNPG/plateforme du 29 novembre 2026, dont l’amendement D-A.)

| Chantier | État vérifié | Condition de réception |
|---|---|---|
| 0.1 · harnais | PR #1 fusionnée sur `main` le 29 novembre à 22 h 46 UTC, commit `df9c035160cc8a9fd90345d5d3a88a1102aeef04`. L'owner a placé la contre-revue dans une PR de suivi. La PR #7 est fermée. La mise à jour groupée des dépendances (PR #26) est fusionnée sur `main` le 30 novembre à 00 h 56 UTC (29 novembre à 19 h 56 HNE, commit `f0e5e57428decb91831845167a2c152624ef9683`). | Suivre la contre-revue séparément. La règle du lot reste « CI et deux revues ». La fusion seule ne donne pas de reçu pour chaque contrôle. [PR #1](https://github.com/rhanka/sentbase/pull/1) · [PR #7](https://github.com/rhanka/sentbase/pull/7) · [PR #26](https://github.com/rhanka/sentbase/pull/26) |
| 0.2 et 1.0 · protection et reprise | D-A est tranchée. Les mécanismes par fournisseur et les exercices par tenant restent à recevoir. | Un inventaire par digest, puis une restauration chronométrée et protégée sur le parc concerné. |
| 0.3 · bibliothèques | Carte L0/E0 révisée. Le 29 novembre, sentropic signale que la logique est intégrée à cluster-mesh (79 fichiers), auth-hono (11), llm-gateway (9) et comments (9). Il n'existe ni bibliothèque séparée de tenancy, secrets ou authority, ni export générique de grants. | L’architecte sentropic confirme les exports, ports et trains. Les signataires attestent le même SHA-256, puis chaque livraison est qualifiée sur preuves. |
| 3.1 · avenant G0 Engram | La branche principale porte l'avenant **v0.2.1** (PR #470 puis #472), relu au commit `8768d3b19742b493fb64e44c34b6fd78b95f4373`. Il comprend types logiques, données sensibles, besoin de chiffrement par colonne et résidence hors du modèle. Les lots Engram 1a à 9b sont fusionnés, y compris 7a/7b. | Recueillir la validation owner finale de l'avenant v0.2.1 (encore marquée en attente à l'en-tête du texte Engram et au lot 3.1 de r3), recevoir l'unité minimale DS7, le lot 10 de conformité et la publication exacte. Le contrat du compilateur rattache ses vérifications à cet avenant. [Avenant épinglé](https://github.com/rhanka/engram/blob/8768d3b19742b493fb64e44c34b6fd78b95f4373/spec/SPEC_ONTOLOGY_GUARDIAN_G0_AMENDMENT_DATA_MODELS.md) |

## 2. Sort des lots du macro-plan r2

Le §11 du dossier r3 organise **41 lots en six paliers**. Le macro-plan r2 antérieur aux décisions n'a pas encore été relu. Les travaux repris en héritent le statut et leurs enveloppes seront confirmées à l'ouverture. (Dossier lakehouse r3, §11.3. Macro-plan sentbase r2 antérieur aux décisions, §§4.6 et 5.2.)

| Sort | Lots | Effet |
|---|---|---|
| 21 conservés | MG0 à MG5 (MG2 = 0.1), TR1 à TR4, DS0, DS2, DS6, DS9 (= 1.4), DS11 (= 1.6), DS13, EN1 à EN5 | Reprise du dépôt et de Track, socle, suite OAuth, pilote, livraison et premières preuves du moteur — avec un amendement ponctuel du 29 novembre sur MG2 (= 0.1) : la garde d'identités admet `Fabien Antoine <fabien.antoine@m4x.org>` sur les nouveaux commits (au lieu du `noreply` exclusif prévu par r2 §4.6), sans réécrire l'historique déjà publié. Les conditions de reprise des travaux CNPG locaux pour MG0 et MG4 figurent au §3. |
| 8 modifiés | DS1 → 0.3, DS3 → 0.2, DS4 → 1.0, DS5 → 1.3, DS7, DS8 → 1.2, DS10 → 1.5, DS12 → 3.3 | Contrats de bibliothèque, admission des images, protection des archives, passerelle par tenant, unité Engram, profils CNPG, restauration et tests d'évolution. |
| 0 retiré | Aucun | Les 29 lots du macro-plan r2 ont une destination. |
| 12 nouveaux | 1.1, SC1, 2.1 à 2.5, 3.1, SC2, 3.2, 3.4, 4.1 | Archiveur CNPG, échange de jetons, plan S3, modèles Engram, droits, émetteurs, vérification OpenERP et graphe. |

| Palier | Produit et preuve de sortie |
|---|---|
| P0 · socle | Kit de test, inventaire des images, licences et contrats L0/E0 signés. |
| P1 · PostgreSQL et CNPG | Reprise du parc dès 1.0. Puis archiveur qualifié, profils CNPG, passerelle, exercice de restauration et installation du produit par un tiers. |
| P2 · lecture S3 | Worker DuckDB par tenant, seuils de fraîcheur et de latence mesurés, accès croisés refusés, catalogue restauré, export Iceberg relu par un autre client. |
| P3 · modèles Engram | Task v1 donne DDL, politiques RLS, route et table S3. Le lot 3.3 teste la migration et les mutants. Le lot 3.4 vérifie l'aller-retour OpenERP. |
| P4 · graphe | Vues en lecture seule sur les mêmes objets, avec les mêmes refus d'accès. La vue graphe de Task arrive en 4.1. |
| P5 · moteur | Sous réserve de la décision owner **D-B**, EN1 à EN5 livrent la CI moteur conteneurisée, le banc face à PostgreSQL, G1 et le début de G2. Aucun tenant prévu à ce palier. |

## 3. Vague immédiate et preuves attendues

Les fourchettes sont des **heures de travail actif par lane**, sans engagement calendaire. Tout lot de plus de 168 h-lane se redécoupe avant ouverture. Les travaux en parallèle ne s'additionnent pas en délai. (Dossier lakehouse r3, §11.2.)

| Ordre d'activation | Travail et enveloppe | Preuve avant de poursuivre |
|---|---|---|
| 1 · lot 0.2 | **12–32 h-lane.** Appliquer D-A. Établir la nomenclature des composants (SBOM), le verdict par composant et par digest (« conforme », « exception reçue » sur décision datée pour ce digest, ou « bloqué ») et l'inventaire des images finales et de leurs bases. Vérifier la présence de `pg_basebackup` et de `pg_receivewal` dans les images utilisées. Si les outils manquent, inclure et qualifier une nouvelle image. Comparer la protection côté serveur et côté client pour chaque fournisseur. | Mécanisme de protection reçu chez le fournisseur du tenant, clé et procédure de restauration définies. Condition préalable à toute archive réelle de 1.0. |
| 2 · lot 1.0 | **12–32 h-lane.** Outiller PostgreSQL simple avec `archive_command`, `pg_basebackup`, s5cmd et `archive_timeout` à 5 min, sans opérateur CNPG. Construction et essais synthétiques possibles pendant 0.2. Chaque tenant opère la copie hors domaine de panne. | Détecter un trou de WAL et restaurer à un instant choisi. Chronométrer sur une copie tenant avec objectifs de perte/reprise de 15 min / 2 h, ou 1 h / 4 h en géoreprise. Avec chiffrement côté client, prouver la restauration avec la clé du tenant et le refus sans elle. Le tenant décide de l'activation et la consigne. Jusqu'à cette activation, la perte maximale reste de 24 h. |
| En parallèle · lot 0.3 | **8–20 h-lane.** sentbase et s-conductor confrontent les lignes L0, Engram qualifie les siennes. Identifier exports, propriétaires, pairs, preuves et épingles manquantes. | Même SHA-256 dans les deux dépôts, signatures datées et lignes non résolues explicites. Le droit analytique et le contrat S3/DuckLake L0-11 destiné aux workers restent à recevoir avant leur usage. |
| En parallèle · reprise d'opendb | **MG0 4–10, MG1 2–6, MG3 16–40, MG4 2–6 h-lane (+ rejeu CNPG).** Étendre MG0 aux branches et worktrees CNPG non poussés d'`opendb`, restaurer et vérifier les sauvegardes hors volume, formaliser le reçu MG1, réaliser le déplacement sans perte sous `engine/` (MG3) et rejouer les branches CNPG dans `rhanka/sentbase` sous `@sentropic/sentbase-cloudnative` avec l'identité `m4x.org` et la garde d'attribution verte. La fusion du backlog Track suit TR2/TR3. | MG4 attend le reçu « zéro perte » de MG3, le reçu de sauvegarde/rejeu des branches CNPG locales d'`opendb`, les références vérifiées et une CI verte sur `main` avant archivage et redirection d'`opendb`. Sa suppression éventuelle (MG5) demeure soumise à un accord explicite distinct (macro-plan r2, lots MG0–MG5). |

## 4. Dépendances et autorisations

- **k8s.** Demander le GO pour l'opérateur CNPG, les nœuds et les namespaces de test `test-*` / `e2e-*`. Le lot 1.1 exige un cluster jetable et le lot 1.2 mesure les profils CNPG. Sans ces primitives, la voie de déploiement s'arrête après 1.0. KEDA reste conditionnel. Chaque bascule de production exige son propre reçu tenant.
- **Archiveur.** Au lot 1.1, comparer le plugin CNPG-I Node/TS et la chaîne `pg_receivewal` sur restauration, trous, bascule, montée de version et protection. Si le plugin gagne, présenter son classement séparément à l'owner et à k8s. Si aucune voie ne passe, revenir au scénario D1-A et présenter WAL-G séparément. L'admission du binaire Rust `supabase/etl`, s'il gagne le lot 2.2, a aussi son propre jalon.
- **Engram.** L'alignement de l'épingle cluster-mesh ouvre DS7. Sur sentropic `origin/main`, le pair et le catalogue admettent déjà `>=0.22.0 <0.29.0`, avec 0.28.0 en développement. DS7 fournit l'unité minimale. Le lot 3.1 attend cette unité pour sa réception. Le lot 10 vérifie la livraison et L0-9 exige un essai du vérificateur de paire depuis cluster-mesh sur **la version publiée reçue en L0-7**. Aligner à nouveau la plage si cette version en sort. [Manifeste](https://github.com/rhanka/sentropic/blob/361f56f69b1eb7c5dd64d0bd841dfef8c126e7ab/packages/cluster-mesh/package.json#L269) · [catalog.ts:18](https://github.com/rhanka/sentropic/blob/361f56f69b1eb7c5dd64d0bd841dfef8c126e7ab/packages/cluster-mesh/src/modules/catalog.ts#L18)
- **sentropic.** DS6 extrait les stores OAuth avant la passerelle 1.3. SC1 qualifie la liaison RFC 8693 si la passerelle accepte les jetons échangés dès P1. SC2 définit le droit analytique avant les workers 2.3, puis les règles, le traducteur et l'oracle avant 3.2. Les enveloppes SC1/SC2 restent à fournir par s-conductor avant P1/P2. Le responsable de chaque train en confirme le périmètre et la charge.
- **Réceptions produit.** Le pilote 1.4 fixe son seuil avant mesure. P1 attend le pilote, la reprise 1.5 et DS7. Les lots 2.2 et 2.3 fixent leurs seuils avant les mesures. Les émetteurs 3.2 attendent 1.3, 3.1 et SC2. Chaque release de palier revient à l'owner après les reçus de ses lots. Les lots hérités conservent leurs gates owner non tranchées le 29 novembre : **D-B** avant d'ouvrir EN1 (chaîne Rust et image moteur expérimentale) et **D-C** avant toute publication de TR4 (`docs/memory/opendb.md`) dans le dépôt public. (Dossier lakehouse r3, §§11.2–11.4. Macro-plan sentbase r2, §§5.2 et 7.)

## 5. Routage des lanes et arbitrages à anticiper

| Travail | Routage owner du 14 novembre |
|---|---|
| Conception | Carbon |
| Revue de conception | Muse Wonder |
| Code simple, dont l'outillage Node/TS de 1.0 | Ember |
| Code complexe | Argon |
| Revue du code produit par Argon | Muse 1.3 |
| Repli autorisé | Opus |

La co-signature du lot 0.3 porte sur la carte L0. L’ouverture de chaque lot de réalisation dépend ensuite des reçus d’entrée indiqués aux §§3 et 4.

**Deux interventions à anticiper pour la vague immédiate**

1. **Parrainer la demande de GO k8s** pour le cluster de test et l'opérateur. k8s donne l'accord technique avant les travaux CNPG au-delà de 1.0.
2. **Confirmer le mandat côté s-conductor** pour nommer les responsables de DS6, SC1 et SC2, identifier leurs trains et chiffrer SC1 et SC2. Ces engagements permettent de préparer la co-signature L0.

**Deux décisions du propriétaire restent ouvertes**

1. **D-B, chaîne Rust et image moteur expérimentale (entrée de P5 / EN1).** B1, recommandé dans le macro-plan r2, admet la chaîne Rust en CI et la publication de l’image expérimentale. L’exécution reste limitée aux bancs CI et aux namespaces `test-*`/`e2e-*` jusqu’à G1–G9, avec GO k8s pour l’admission en cluster. B2 ouvre le cluster partagé dès G1. B3 conserve le moteur en source seule. Cet arbitrage est hors du chemin critique de P1 à P4.
2. **D-C, publication de la mémoire d’`opendb` (TR4).** C1 publie la mémoire distillée et expurgée dans `docs/memory/opendb.md` après scans des secrets et données personnelles et double revue. C2 limite la publication à la chronologie et au journal des décisions, avec le reste dans un dépôt privé. C3 garde toute la mémoire privée. TR1 et TR2 peuvent avancer en privé avant la décision. (Macro-plan sentbase r2, §7, D-B et D-C.)
