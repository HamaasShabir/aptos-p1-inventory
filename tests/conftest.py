"""Fixtures for tests that run against the compose stack."""
import os
import time

import asyncpg
import httpx
import pytest

from harness import datagen

DB_URL = os.getenv("DB_URL", datagen.DEFAULT_DB_URL)
BASE_URL = os.getenv("BASE_URL", "http://localhost:8080")


@pytest.fixture
async def pool():
    pool = await asyncpg.create_pool(DB_URL, min_size=1, max_size=5)
    yield pool
    await pool.close()


@pytest.fixture
def reseed():
    """await reseed("flash"): wipes all data and loads a scenario."""
    async def _reseed(scenario: str = "worked-examples", seed: int = datagen.DEFAULT_SEED):
        await datagen.seed_db(DB_URL, scenario, seed)

    return _reseed


@pytest.fixture
def load():
    """await load(nodes, skus, stock): wipes all data and inserts a custom fixture."""
    async def _load(nodes: list, skus: list, stock: list):
        await datagen.load_stock(DB_URL, nodes, skus, stock)

    return _load


@pytest.fixture
async def client():
    limits = httpx.Limits(max_connections=400)
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30, limits=limits) as client:
        yield client


@pytest.fixture(scope="session", autouse=True)
def nginx_reaches_both_replicas():
    """After compose recreates the replicas, nginx needs up to its DNS `valid` time
    (5 s) to find their new addresses. Wait for that instead of restarting nginx."""
    seen = set()
    with httpx.Client(base_url=BASE_URL, timeout=2) as client:
        for _ in range(150):
            try:
                seen.add(client.get("/health").headers.get("X-Replica"))
            except httpx.HTTPError:
                pass
            if {"app1", "app2"} <= seen:
                return
            time.sleep(0.2)
    raise RuntimeError(f"nginx reached only {seen} within 30 s")
