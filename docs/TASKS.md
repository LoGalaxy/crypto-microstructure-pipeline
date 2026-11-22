# Plan de travail : tâches de 2 à 4 heures

> Projet COMP4651 : pipeline de microstructure de marché crypto
> Rendu final : **1er décembre 2026, 23h59** (rapport + code). Oral : **17 novembre**.

## Comment utiliser ce document

- Chaque tâche dure **2 à 4 heures** et a un **critère de fin vérifiable** : soit il est rempli, soit la tâche n'est pas finie.
- Coche la case `[x]` quand c'est fait, et note la date.
- Respecte l'ordre des **dépendances** (colonne « Après »). Une tâche dont les prérequis ne sont pas finis ne doit pas être commencée.
- **Priorité** :
  - **P1** = indispensable pour la note. À faire en premier.
  - **P2** = bonus qui fait la différence. Seulement si tu es dans les temps.
- Si tu dépasses une tâche de plus de 50 %, arrête-toi et demande-toi pourquoi (blocage technique ? tâche mal découpée ?).
- À la fin de chaque session : un commit Git + une ligne dans `NOTES.md` (fait / bloqué / prochaine étape).

## Vue d'ensemble

| Phase | Période | Objectif | Heures (P1 / total) |
|---|---|---|---|
| 0 | 8 nov. | Rendre les slides | groupe |
| 1 | 9 → 16 nov. | Version minimale de bout en bout + oral | 26 h / 29 h |
| 2 | 17 → 23 nov. | Système complet, baseline, cloud | 30 h / 38 h |
| 3 | 24 → 28 nov. | Expériences et étude du signal | 18 h / 28 h |
| 4 | 28 nov. → 1er déc. | Finalisation du code et du rendu | 9 h / 9 h |
| | | **Total** | **≈ 83 h / 104 h** |

Si tu prends du retard, coupe les tâches **P2** en premier, dans cet ordre : T32, T27, T14, T21, T26b.

---

## Phase 0 : rendu des slides (8 novembre)

- [ ] **T00** Compléter le PowerPoint (numéro de groupe, noms, état d'avancement) et le rendre sur Canvas avant 23h59. *Groupe.*
- [ ] **T00b** Demander au TA si les slides peuvent être mises à jour pour l'oral du 17. *15 min.*

---

## Phase 1 : version minimale de bout en bout (9 → 16 novembre)

**But de la semaine :** un trade lu dans un fichier Binance doit apparaître, agrégé, dans un graphique Grafana. Même moche, même sur un seul jour de données.

| ✓ | ID | Tâche | Durée | Prio | Après | Critère de fin |
|---|---|---|---|---|---|---|
| [ ] | T01 | Créer le dépôt GitHub, l'arborescence (`ingest/`, `producer/`, `streaming/`, `batch/`, `bench/`, `analysis/`, `infra/`, `tests/`), `.gitignore`, environnement Python (`requirements.txt`), `NOTES.md` | 2 h | P1 | — | Dépôt en ligne, les 3 autres membres y ont accès |
| [ ] | T02 | `docker-compose.yml` avec Kafka (mode KRaft, sans Zookeeper) ; créer le topic `trades` | 3 h | P1 | T01 | Un message envoyé avec la CLI Kafka est relu par un consumer |
| [ ] | T03 | Ajouter TimescaleDB et Grafana au Compose ; lancer un job PySpark minimal qui lit Kafka (package `spark-sql-kafka`) | 3–4 h | P1 | T02 | `docker compose up` démarre tout ; Spark affiche dans la console un message lu depuis Kafka |
| [ ] | T04 | Script de téléchargement des `aggTrades` Binance (1 jour, BTCUSDT) ; inspecter le fichier : en-tête présent ?, unité de `time` (ms ou µs) ?, types | 2–3 h | P1 | T01 | Script relançable ; unité de temps et schéma notés dans `NOTES.md` |
| [ ] | T05 | Conversion CSV → Parquet partitionné `symbol=…/date=…/`, avec schéma typé | 2–3 h | P1 | T04 | DuckDB lit le Parquet ; le nombre de lignes est identique à celui du CSV |
| [ ] | T06 | Producteur de replay v1 : lit le Parquet trié par `time`, envoie du JSON dans Kafka avec la clé = symbole, à vitesse maximale | 3 h | P1 | T02, T05 | Nombre de messages dans le topic = nombre de lignes du fichier |
| [ ] | T07 | Streaming v1 : lire Kafka, parser le JSON, créer `event_time`, barres OHLCV d'une minute avec `min_by`/`max_by`, sortie console | 3–4 h | P1 | T03, T06 | Barres cohérentes affichées (prix plausibles, dates correctes) |
| [ ] | T08 | Table TimescaleDB (hypertable `bars_1m`) + écriture via `foreachBatch` en JDBC, avec checkpoint | 3–4 h | P1 | T07 | Les barres apparaissent en base (`SELECT count(*)` > 0) |
| [ ] | T09 | Connecter Grafana à TimescaleDB ; tableau de bord prix et volume ; capture d'écran pour l'oral | 2 h | P1 | T08 | Graphique visible et rafraîchi pendant un replay |
| [ ] | T10 | Tests unitaires des features sur un mini-jeu de données écrit à la main : signe de `is_buyer_maker`, open/close par `event_time`, VWAP, OFI | 2–3 h | P2 | T07 | `pytest` passe ; un test échoue si on inverse le signe |
| [ ] | T11 | Préparer l'oral avec le groupe : mettre à jour la slide d'avancement, répétition chronométrée (≤ 12 min), liste de questions probables | 2–3 h | P1 | T09 | Répétition complète sous 12 minutes, chacun parle environ 3 minutes |

---

## Phase 2 : système complet (17 → 23 novembre)

**But de la semaine :** toutes les features, le chemin batch, le baseline, la mesure de latence et le déploiement cloud. À la fin, on peut lancer une expérience.

| ✓ | ID | Tâche | Durée | Prio | Après | Critère de fin |
|---|---|---|---|---|---|---|
| [ ] | T12 | Producteur v2 : facteur de vitesse (×1, ×10, ×100, max), plusieurs symboles, champ `t_produce`, arguments en ligne de commande | 3 h | P1 | T06 | En ×10, un replay d'une heure dure environ 6 minutes |
| [ ] | T13 | Toutes les features par fenêtre : VWAP, volume signé, OFI normalisé, nombre de trades ; fenêtres de 1 s et 1 min | 3 h | P1 | T08 | Colonnes présentes en base pour les deux tailles de fenêtre |
| [ ] | T14 | Volatilité réalisée sur fenêtre glissante (5 min) ; si trop complexe en streaming, la calculer par une vue TimescaleDB à partir des barres d'1 s | 2–3 h | P2 | T13 | Valeurs positives et plausibles ; choix documenté |
| [ ] | T15 | Instrumentation de latence : `t_spark` (début du micro-batch) et `t_write` (après écriture) ; table `latency` | 3 h | P1 | T12, T13 | Pour chaque fenêtre, `t_write − t_produce` est calculable en SQL |
| [ ] | T16 | Paramétrer trigger, watermark et mode de sortie via un fichier de config ; tester un redémarrage depuis le checkpoint | 3 h | P1 | T13 | Après arrêt et relance, pas de trou ni de doublon en base |
| [ ] | T17 | Extraire le calcul des features dans un module partagé ; job Spark **batch** qui calcule les mêmes features sur le Parquet | 3–4 h | P1 | T13 | Le batch produit une table `bars_1m_batch` |
| [ ] | T18 | Baseline DuckDB : mêmes features en SQL sur le même Parquet | 3 h | P1 | T05 | Sortie DuckDB sur 1 jour, même schéma que le batch |
| [ ] | T19 | Test de cohérence : streaming = Spark batch = DuckDB, fenêtre par fenêtre (tolérance sur les flottants) | 3 h | P1 | T16, T17, T18 | Script qui affiche 0 écart, ou des écarts expliqués (données en retard ignorées par le watermark) |
| [ ] | T20 | Télécharger et convertir le gros volume : 2 à 4 symboles, plusieurs semaines à quelques mois (à lancer en fond) | 2–3 h | P1 | T05 | Taille totale et nombre de lignes notés (utile pour le rapport) |
| [ ] | T21 | Tableau de bord Grafana complet : OFI, latence p50/p95, consumer lag | 2 h | P2 | T15 | Dashboard exporté en JSON dans le dépôt |
| [ ] | T22 | Cloud : créer la VM (ou Dataproc), alerte de budget, installer Docker, déployer le Compose | 3–4 h | P1 | T16 | Le pipeline tourne sur la VM ; procédure notée dans le README |
| [ ] | T23 | Harnais de benchmark : un script lance une configuration N fois (paramètres en entrée), attend la fin, collecte les mesures dans un CSV | 4 h | P1 | T15 | `python bench/run.py --speed max --partitions 4 --reps 3` produit un CSV |
| [ ] | T24 | Collecte des ressources et du lag : CPU/mémoire (`docker stats`), consumer lag Kafka, enregistrés pendant chaque run | 2–3 h | P1 | T23 | Colonnes CPU, mémoire et lag dans le CSV du harnais |

---

## Phase 3 : expériences et étude du signal (24 → 28 novembre)

**Rappel méthode :** une seule variable à la fois, échauffement exclu, 3 à 5 répétitions, percentiles p50/p95/p99, configuration notée pour chaque run. **Éteins la VM après chaque session.**

| ✓ | ID | Tâche | Durée | Prio | Après | Critère de fin |
|---|---|---|---|---|---|---|
| [ ] | T25 | **E1 Saturation** : vitesse de replay croissante jusqu'à ce que le lag explose | 3 h | P1 | T22, T24 | CSV + débit maximal soutenable identifié |
| [ ] | T26 | **E2 Scaling** : nombre de cœurs Spark (1, 2, 4, 8) à partitions fixes | 3 h | P1 | T25 | CSV + accélération calculée |
| [ ] | T26b | E2 bis : nombre de partitions Kafka (1, 2, 4, 8) | 2 h | P2 | T26 | CSV |
| [ ] | T27 | **E3** Trigger et watermark : latence vs pourcentage de données en retard perdues | 3 h | P2 | T19, T24 | CSV + compromis décrit en 3 phrases |
| [ ] | T28 | **E4** Spark batch vs DuckDB selon le volume (1 jour, 1 semaine, 1 mois, tout) | 3 h | P1 | T17, T18, T20 | CSV + point de bascule identifié (ou absence de bascule, expliquée) |
| [ ] | T29 | Script de graphiques : une figure propre par expérience, avec barres d'erreur, enregistrées dans `results/figures/` | 3 h | P1 | T25, T26, T28 | Figures générées automatiquement à partir des CSV |
| [ ] | T30 | Jeu de données du signal : OFI de la minute `t` joint au rendement de `t+1` ; **test anti-look-ahead** (la cible commence strictement après la fenêtre) | 3 h | P1 | T17 | Table prête + test qui échoue si on décale la jointure dans le mauvais sens |
| [ ] | T31 | IC de Spearman par jour + analyse par déciles + graphique | 3 h | P1 | T30 | IC moyen, part des jours positifs, graphique des 10 déciles |
| [ ] | T32 | Découpage temporel in-sample / out-of-sample (walk-forward) + rendement net de frais (≈ 20 bp aller-retour) | 3 h | P2 | T31 | Tableau brut vs net ; conclusion honnête |
| [ ] | T33 | Fin des expériences : sauvegarder tous les CSV dans le dépôt, **supprimer la VM**, vérifier la facture | 1–2 h | P1 | T25–T32 | Plus aucune ressource cloud active |

---

## Phase 4 : finalisation (28 novembre → 1er décembre)

| ✓ | ID | Tâche | Durée | Prio | Après | Critère de fin |
|---|---|---|---|---|---|---|
| [ ] | T34 | README final : schéma d'architecture, installation en une commande, reproduction des expériences, figures clés | 3 h | P1 | T29 | Un camarade suit le README sans ton aide |
| [ ] | T35 | Nettoyage du code (noms, commentaires, code mort) + tableau « composants réutilisés / développés par le groupe » | 2–3 h | P1 | T33 | Tableau envoyé à la personne qui rédige le rapport |
| [ ] | T36 | Reproduction depuis un clone propre, création du ZIP pour Canvas, dernier commit taggé `v1.0` | 2 h | P1 | T34, T35 | ZIP testé ; tag présent sur GitHub |

---

## Tâches du reste du groupe (rapport, en parallèle)

À répartir entre les 3 autres membres. Le rapport fait **5 000 mots maximum**, en une colonne, police ≥ 10 pt.

| ✓ | ID | Tâche | Quand | Dépend de |
|---|---|---|---|---|
| [ ] | R1 | Motivation, contexte et état de l'art (streaming, microstructure, OFI) | dès le 17 nov. | — |
| [ ] | R2 | Section conception : architecture, choix des technologies et justification | 18–23 nov. | T13, T16 |
| [ ] | R3 | Section implémentation : composants, tableau réutilisé / développé | 23–28 nov. | T35 |
| [ ] | R4 | Section expériences : protocole, environnement, configurations | 24–28 nov. | T23 |
| [ ] | R5 | Résultats et analyse : figures, interprétation, effet des choix de conception | 28–30 nov. | T29, T31 |
| [ ] | R6 | Limites, conclusion, références | 29–30 nov. | R5 |
| [ ] | R7 | Relecture croisée complète, comptage des mots, export PDF | 30 nov. | R1–R6 |

**Important :** chaque membre doit pouvoir expliquer le système aux questions. Prévois une **démo de 30 minutes** pour eux après T09 et après T19.

---

## Journal de bord (modèle pour `NOTES.md`)

```
## 2026-11-09 — T01, T02
Fait : dépôt créé, Kafka démarre, topic trades créé.
Bloqué : rien.
Prochaine étape : T03 (Spark lit Kafka).
Temps passé : 4 h 30 (prévu 5 h).
```
