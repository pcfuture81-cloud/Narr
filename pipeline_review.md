# Revue de performance — `pipeline_live.py` (v5)

## Goulots d'étranglement majeurs

1. **Beaucoup d'appels HTTP séquentiels** dans `phase_scan`, `phase_analyze` et `guardian_cycle`.
2. **Backpressure insuffisante**: pas de limite globale de concurrence par API/provider.
3. **Dépendance aux boucles synchrones pour CSV + DB** pendant le hot path.
4. **Calculs répétés** (scores, parse d'objets, conversions de prix) sans cache court-terme.
5. **Global state mutable** très large, qui complique l'optimisation et les tests ciblés.

## Gains attendus (ordre de grandeur)

- Scan/analyse token: **x2 à x6** selon la latence réseau.
- Cycle guardian multi-positions: **~40–70%** plus rapide via fetch consolidé + map locale.
- Réduction du bruit API (429/timeouts): **~30–50%** grâce à retries avec jitter + limites de concurrence.

## Plan d'amélioration priorisé

### P0 — Très impactant

- Introduire un client HTTP mutualisé avec:
  - `TCPConnector(limit=..., ttl_dns_cache=...)`
  - timeout centralisé
  - retries exponentiels + jitter
  - semaphore globale + semaphores par provider.
- Paralléliser:
  - lots DexScreener/Birdeye dans le scan
  - `analyze` token par token via `asyncio.gather` borné.

### P1 — Important

- Ajouter des **caches TTL**:
  - token overview/security (Birdeye)
  - pair lookups DexScreener
  - SOL price (30–60s).
- Isoler les écritures DB/CSV du chemin critique via lot/buffer.

### P2 — Qualité / maintenabilité

- Encapsuler l'état global dans une classe `EngineState`.
- Ajouter des métriques de cycle (`duration`, `api_calls`, `cache_hits`).
- Activer un mode benchmark local (`--benchmark-cycles N`).

## Livrable joint

Le fichier `pipeline_live_optimized.py` fournit un squelette exécutable orienté performance:
- client HTTP optimisé,
- scan concurrent,
- analyse concurrente,
- cache TTL léger,
- semaphores de protection.

Il est conçu pour être intégré progressivement à votre pipeline actuel.
