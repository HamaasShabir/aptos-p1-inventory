"""Fixtures for tests that run against the compose stack."""
import os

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
async def client():
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=15) as client:
        yield client
