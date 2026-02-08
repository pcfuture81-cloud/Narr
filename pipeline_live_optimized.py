#!/usr/bin/env python3
"""
pipeline_live_optimized.py

Refactor orienté performance du pipeline live:
- HTTP client mutualisé avec retries + jitter + semaphores
- Scans multi-sources en concurrence bornée
- Analyse tokens en parallèle
- Cache TTL court-terme pour éviter les appels redondants

Ce module sert de base d'intégration progressive dans le pipeline v5.
"""

from __future__ import annotations

import asyncio
import random
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import aiohttp


DEXSCREENER_TOKENS = "https://api.dexscreener.com/tokens/v1/solana"
DEXSCREENER_PROFILES = "https://api.dexscreener.com/token-profiles/latest/v1"
DEXSCREENER_SEARCH = "https://api.dexscreener.com/latest/dex/search"
RUGCHECK_BASE = "https://api.rugcheck.xyz/v1"

VALID_DEX_PREFIXES = ("pumpswap", "raydium", "meteora", "orca")
HEADERS = {"User-Agent": "NanoBot/6.0", "Accept": "application/json"}


@dataclass
class RuntimeConfig:
    request_timeout_s: float = 12.0
    retries: int = 2
    retry_base_delay_s: float = 0.6
    global_concurrency: int = 32
    dexscreener_concurrency: int = 16
    birdeye_concurrency: int = 8
    analyze_concurrency: int = 20
    min_liquidity_usd: float = 2_000
    min_volume_1h_usd: float = 200
    min_market_cap: float = 2_000
    max_market_cap: float = 10_000_000


class TTLCache:
    def __init__(self, ttl_s: int, max_size: int = 10_000) -> None:
        self.ttl_s = ttl_s
        self.max_size = max_size
        self._store: dict[str, tuple[float, Any]] = {}

    def get(self, key: str) -> Any | None:
        item = self._store.get(key)
        if not item:
            return None
        ts, value = item
        if (time.time() - ts) > self.ttl_s:
            self._store.pop(key, None)
            return None
        return value

    def set(self, key: str, value: Any) -> None:
        if len(self._store) >= self.max_size:
            oldest = min(self._store, key=lambda k: self._store[k][0])
            self._store.pop(oldest, None)
        self._store[key] = (time.time(), value)


@dataclass
class EngineState:
    seen_tokens: TTLCache = field(default_factory=lambda: TTLCache(ttl_s=900, max_size=40_000))
    pair_cache: TTLCache = field(default_factory=lambda: TTLCache(ttl_s=30, max_size=25_000))
    rug_cache: TTLCache = field(default_factory=lambda: TTLCache(ttl_s=180, max_size=25_000))


class AsyncHTTP:
    def __init__(self, cfg: RuntimeConfig) -> None:
        self.cfg = cfg
        self.timeout = aiohttp.ClientTimeout(total=cfg.request_timeout_s)
        self.conn = aiohttp.TCPConnector(limit=cfg.global_concurrency, ttl_dns_cache=300)
        self.session: aiohttp.ClientSession | None = None
        self.sem_global = asyncio.Semaphore(cfg.global_concurrency)
        self.sem_dex = asyncio.Semaphore(cfg.dexscreener_concurrency)

    async def __aenter__(self) -> "AsyncHTTP":
        self.session = aiohttp.ClientSession(connector=self.conn, timeout=self.timeout)
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if self.session:
            await self.session.close()

    async def get_json(self, url: str, *, params: dict | None = None, headers: dict | None = None, use_dex_sem: bool = False) -> Any | None:
        if not self.session:
            raise RuntimeError("AsyncHTTP session not initialized")

        sem = self.sem_dex if use_dex_sem else self.sem_global
        hdrs = headers or HEADERS

        for attempt in range(self.cfg.retries + 1):
            try:
                async with sem:
                    async with self.session.get(url, params=params, headers=hdrs) as resp:
                        if resp.status == 200:
                            return await resp.json()
                        if resp.status in (429, 500, 502, 503, 504):
                            delay = self.cfg.retry_base_delay_s * (2**attempt) + random.uniform(0, 0.2)
                            await asyncio.sleep(delay)
                            continue
                        return None
            except (aiohttp.ClientError, asyncio.TimeoutError):
                if attempt >= self.cfg.retries:
                    return None
                delay = self.cfg.retry_base_delay_s * (2**attempt) + random.uniform(0, 0.2)
                await asyncio.sleep(delay)
        return None


def dex_ok(dex_id: str) -> bool:
    if not dex_id:
        return False
    low = dex_id.lower()
    return any(low.startswith(prefix) for prefix in VALID_DEX_PREFIXES)


def normalize_pair(pair: dict[str, Any]) -> dict[str, Any] | None:
    base = pair.get("baseToken", {})
    address = base.get("address")
    if not address or pair.get("chainId") != "solana":
        return None

    liq = pair.get("liquidity", {})
    vol = pair.get("volume", {})
    pc = pair.get("priceChange", {})
    txns = pair.get("txns", {})

    return {
        "address": address,
        "symbol": base.get("symbol", "???"),
        "dex": pair.get("dexId", ""),
        "price_usd": float(pair.get("priceUsd", 0) or 0),
        "market_cap": float(pair.get("marketCap", 0) or 0),
        "liquidity_usd": float(liq.get("usd", 0) or 0),
        "volume_1h": float(vol.get("h1", 0) or 0),
        "volume_24h": float(vol.get("h24", 0) or 0),
        "price_change_5m": float(pc.get("m5", 0) or 0),
        "price_change_1h": float(pc.get("h1", 0) or 0),
        "buys_1h": int(txns.get("h1", {}).get("buys", 0) or 0),
        "sells_1h": int(txns.get("h1", {}).get("sells", 0) or 0),
    }


def is_valid_token(token: dict[str, Any], cfg: RuntimeConfig) -> bool:
    if not token.get("price_usd"):
        return False
    if not dex_ok(token.get("dex", "")):
        return False
    liq = token.get("liquidity_usd", 0)
    vol_1h = token.get("volume_1h", 0)
    mcap = token.get("market_cap", 0)
    c5m = token.get("price_change_5m", 0)

    if liq < cfg.min_liquidity_usd or vol_1h < cfg.min_volume_1h_usd:
        return False
    if mcap < cfg.min_market_cap or mcap > cfg.max_market_cap:
        return False
    if c5m < -30:
        return False
    return True


def quick_score(t: dict[str, Any]) -> int:
    score = 0
    mcap = max(t.get("market_cap", 1), 1)
    liq = max(t.get("liquidity_usd", 0), 0)
    vol_1h = max(t.get("volume_1h", 0), 0)
    b1h = t.get("buys_1h", 0)
    s1h = t.get("sells_1h", 0)
    t1h = b1h + s1h

    ratio = vol_1h / mcap
    if ratio >= 0.25:
        score += 30
    elif ratio >= 0.10:
        score += 20
    elif ratio >= 0.05:
        score += 10

    if t1h > 0:
        br = b1h / t1h
        if br > 0.60:
            score += 25
        elif br > 0.52:
            score += 15

    c5m = t.get("price_change_5m", 0)
    c1h = t.get("price_change_1h", 0)
    if -5 <= c5m <= 10:
        score += 20
    elif c5m < -15:
        score -= 20

    if c1h > 10:
        score += 20

    lm = liq / mcap
    if 0.02 <= lm <= 0.5:
        score += 15

    return max(0, min(100, score))


class OptimizedPipeline:
    def __init__(self, cfg: RuntimeConfig | None = None) -> None:
        self.cfg = cfg or RuntimeConfig()
        self.state = EngineState()

    async def _fetch_pairs_for_addresses(self, http: AsyncHTTP, addresses: list[str]) -> list[dict[str, Any]]:
        chunks = [addresses[i : i + 30] for i in range(0, len(addresses), 30)]

        async def one_chunk(batch: list[str]) -> list[dict[str, Any]]:
            key = f"dex_batch:{','.join(batch)}"
            cached = self.state.pair_cache.get(key)
            if cached is not None:
                return cached
            data = await http.get_json(f"{DEXSCREENER_TOKENS}/{','.join(batch)}", use_dex_sem=True)
            pairs = data if isinstance(data, list) else (data or {}).get("pairs", [])
            self.state.pair_cache.set(key, pairs)
            return pairs

        results = await asyncio.gather(*(one_chunk(c) for c in chunks), return_exceptions=True)
        pairs: list[dict[str, Any]] = []
        for item in results:
            if isinstance(item, Exception):
                continue
            pairs.extend(item)
        return pairs

    async def phase_scan(self, http: AsyncHTTP) -> list[dict[str, Any]]:
        started = time.time()
        all_tokens: dict[str, dict[str, Any]] = {}

        profiles_data = await http.get_json(DEXSCREENER_PROFILES, use_dex_sem=True)
        sol_addrs = []
        if isinstance(profiles_data, list):
            sol_addrs = list({p.get("tokenAddress") for p in profiles_data if p.get("chainId") == "solana" and p.get("tokenAddress")})

        search_terms = ["pumpswap", "solana memecoin", "raydium new", "pump migration", "meteora new", "orca solana"]

        async def fetch_search(term: str) -> list[dict[str, Any]]:
            data = await http.get_json(DEXSCREENER_SEARCH, params={"q": term}, use_dex_sem=True)
            return (data or {}).get("pairs", []) if isinstance(data, dict) else []

        search_results = await asyncio.gather(*(fetch_search(t) for t in search_terms), return_exceptions=True)
        search_pairs: list[dict[str, Any]] = []
        for result in search_results:
            if isinstance(result, Exception):
                continue
            search_pairs.extend(result[:30])

        profile_pairs = await self._fetch_pairs_for_addresses(http, sol_addrs[:300]) if sol_addrs else []

        for pair in profile_pairs + search_pairs:
            norm = normalize_pair(pair)
            if not norm:
                continue
            if not is_valid_token(norm, self.cfg):
                continue
            if self.state.seen_tokens.get(norm["address"]):
                continue
            norm["quick_score"] = quick_score(norm)
            self.state.seen_tokens.set(norm["address"], True)
            current = all_tokens.get(norm["address"])
            if not current or norm["quick_score"] > current["quick_score"]:
                all_tokens[norm["address"]] = norm

        ranked = sorted(all_tokens.values(), key=lambda x: x["quick_score"], reverse=True)
        print(f"[scan] {len(ranked)} tokens en {time.time()-started:.2f}s")
        return ranked[:20]

    async def _rugcheck(self, http: AsyncHTTP, address: str) -> dict[str, Any]:
        cached = self.state.rug_cache.get(address)
        if cached is not None:
            return cached

        data = await http.get_json(f"{RUGCHECK_BASE}/tokens/{address}/report/summary")
        risks = (data or {}).get("risks", []) if isinstance(data, dict) else []
        out = {
            "is_rugged": bool((data or {}).get("rugged", False)) if isinstance(data, dict) else False,
            "rug_score": int((data or {}).get("score", 0)) if isinstance(data, dict) else 0,
            "risks_count": len(risks),
        }
        self.state.rug_cache.set(address, out)
        return out

    async def phase_analyze(self, http: AsyncHTTP, candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        started = time.time()
        sem = asyncio.Semaphore(self.cfg.analyze_concurrency)

        async def analyze_one(token: dict[str, Any]) -> dict[str, Any]:
            async with sem:
                rug = await self._rugcheck(http, token["address"])
                sec = 100
                if rug["is_rugged"]:
                    sec = 0
                else:
                    sec -= min(60, rug["rug_score"] // 300)
                    sec -= min(20, rug["risks_count"] * 4)
                total = round(token["quick_score"] * 0.65 + max(0, sec) * 0.35)
                return {
                    **token,
                    "security_score": max(0, min(100, sec)),
                    "total_score": max(0, min(100, total)),
                    "recommendation": "BUY" if total >= 72 and sec >= 45 else ("WATCH" if total >= 55 else "PASS"),
                }

        analyzed = await asyncio.gather(*(analyze_one(t) for t in candidates), return_exceptions=True)
        final: list[dict[str, Any]] = [a for a in analyzed if isinstance(a, dict)]
        final.sort(key=lambda x: x["total_score"], reverse=True)
        print(f"[analyze] {len(final)} tokens en {time.time()-started:.2f}s")
        return final


async def demo_once() -> None:
    cfg = RuntimeConfig()
    engine = OptimizedPipeline(cfg)

    async with AsyncHTTP(cfg) as http:
        start = datetime.now(timezone.utc)
        scan = await engine.phase_scan(http)
        analyzed = await engine.phase_analyze(http, scan)
        picks = [t for t in analyzed if t["recommendation"] in ("BUY", "WATCH")][:5]
        print(f"UTC: {start.isoformat()} | picks={len(picks)}")
        for p in picks:
            print(f" - {p['symbol']:<10} total={p['total_score']:>3} sec={p['security_score']:>3} q={p['quick_score']:>3}")


if __name__ == "__main__":
    asyncio.run(demo_once())
