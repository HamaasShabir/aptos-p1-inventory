"""Fixtures for tests that run against the compose stack."""
import os

import asyncpg
import httpx
import pytest

from harness import datagen

DB_URL = os.getenv("DB_URL", datagen.DEFAULT_DB_URL)
BASE_URL = os.getenv("BASE_URL", datagen.DEFAULT_BASE_URL)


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
    """await load(nodes, skus, stock, shards=1): wipes all data and inserts a custom fixture."""
    async def _load(nodes: list, skus: list, stock: list, shards: int = 1):
        await datagen.load_stock(DB_URL, nodes, skus, stock, shards)

    return _load


@pytest.fixture
async def client():
    limits = httpx.Limits(max_connections=400)
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30, limits=limits) as client:
        yield client
