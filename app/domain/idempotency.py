"""Idempotency keys, scoped by (endpoint, key). Responses are (status code, body) pairs."""
import hashlib
import json
import uuid

import asyncpg

MISSING_KEY = (400, {"code": "IDEMPOTENCY_KEY_REQUIRED"})
KEY_REUSED = (422, {"code": "IDEMPOTENCY_KEY_REUSED"})


class DuplicateKey(Exception):
    """Another transaction committed this (endpoint, key) first."""


def canonical_json(value) -> str:
    """One byte-for-byte spelling per value. Used for hashing and for response bodies."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def hash_of(request: dict) -> str:
    return hashlib.sha256(canonical_json(request).encode()).hexdigest()


def request_hash(cart_id: str, lines: dict[str, int], ship_to: tuple[float, float]) -> str:
    """lines is {sku: qty}, so the order the client sent them in cannot matter."""
    return hash_of({
        "cart_id": cart_id,
        "lines": [{"sku": sku, "qty": int(qty)} for sku, qty in sorted(lines.items())],
        # Adding 0.0 turns -0.0 into 0.0.
        "ship_to": {"lat": round(ship_to[0], 6) + 0.0, "lon": round(ship_to[1], 6) + 0.0},
    })


async def lookup(pool: asyncpg.Pool, endpoint: str, key: str) -> asyncpg.Record | None:
    """Reads committed rows only, in its own transaction."""
    return await pool.fetchrow(
        "SELECT request_hash, status, response_code, response_body, resource_id FROM idempotency_keys"
        " WHERE endpoint = $1 AND key = $2",
        endpoint, key,
    )


def replay(row: asyncpg.Record, digest: str) -> tuple[int, dict]:
    """The answer to a repeated key whose row is DONE."""
    if row["request_hash"] != digest:
        return KEY_REUSED
    return row["response_code"], json.loads(row["response_body"])


async def claim(conn: asyncpg.Connection, endpoint: str, key: str, digest: str) -> None:
    """Insert the key row. A concurrent duplicate blocks here until we commit or roll back."""
    try:
        await conn.execute(
            "INSERT INTO idempotency_keys (endpoint, key, request_hash, status)"
            " VALUES ($1, $2, $3, 'IN_PROGRESS')",
            endpoint, key, digest,
        )
    except asyncpg.UniqueViolationError as error:
        # The transaction is now aborted. Raising makes the caller's block roll it back.
        raise DuplicateKey() from error


async def complete(
    conn: asyncpg.Connection, endpoint: str, key: str,
    code: int, body: dict, resource_id: uuid.UUID | None,
) -> None:
    """Store the response, in the same transaction as the effects it describes."""
    await conn.execute(
        "UPDATE idempotency_keys SET status = 'DONE', response_code = $3,"
        " response_body = $4::jsonb, resource_id = $5 WHERE endpoint = $1 AND key = $2",
        endpoint, key, code, canonical_json(body), resource_id,
    )


async def store_rejection(
    pool: asyncpg.Pool, endpoint: str, key: str, digest: str, code: int, body: dict
) -> tuple[int, dict]:
    """Store a failure in its own transaction. If the key is already taken, its answer wins."""
    inserted = await pool.fetchval(
        "INSERT INTO idempotency_keys"
        " (endpoint, key, request_hash, status, response_code, response_body)"
        " VALUES ($1, $2, $3, 'DONE', $4, $5::jsonb)"
        " ON CONFLICT (endpoint, key) DO NOTHING RETURNING key",
        endpoint, key, digest, code, canonical_json(body),
    )
    if inserted is not None:
        return code, body
    return replay(await lookup(pool, endpoint, key), digest)
