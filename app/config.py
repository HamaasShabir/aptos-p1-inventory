"""Configuration from environment variables, with defaults."""
import os

REPLICA_ID = os.getenv("REPLICA_ID", "app-local")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://aptos:aptos@postgres:5432/aptos")
PAYMENT_URL = os.getenv("PAYMENT_URL", "http://mock_payment:9000")

RESERVATION_TTL_S = int(os.getenv("RESERVATION_TTL_S", "300"))
LEASE_S = int(os.getenv("LEASE_S", "15"))
PAYMENT_TIMEOUT_S = float(os.getenv("PAYMENT_TIMEOUT_S", "2"))
UNKNOWN_MAX_AGE_S = int(os.getenv("UNKNOWN_MAX_AGE_S", "120"))
SWEEP_INTERVAL_S = float(os.getenv("SWEEP_INTERVAL_S", "1"))
RECOVERY_INTERVAL_S = float(os.getenv("RECOVERY_INTERVAL_S", "1"))
ALLOC_MAX_EXPANSIONS = int(os.getenv("ALLOC_MAX_EXPANSIONS", "50000"))
ALLOC_BUDGET_MS = float(os.getenv("ALLOC_BUDGET_MS", "25"))
DB_POOL_SIZE = int(os.getenv("DB_POOL_SIZE", "20"))
