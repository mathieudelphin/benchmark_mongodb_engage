"""Shared pytest fixtures for Nexthink Engage / Spark MongoDB Atlas demo tests."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

DEMO_DIR = Path(__file__).resolve().parent.parent
if str(DEMO_DIR) not in sys.path:
    sys.path.insert(0, str(DEMO_DIR))

from app.config import get_settings  # noqa: E402
from app.db import detect_topology, ensure_indexes, get_client, get_db  # noqa: E402
from seed import seed_database  # noqa: E402
import web_app  # noqa: E402


@pytest.fixture(scope="session")
def demo_dir() -> Path:
    """Return the absolute path to the `demo/` directory."""
    return DEMO_DIR


@pytest.fixture(scope="session")
def db():
    """Return a connected MongoDB Database handle with the 250k dataset and indexes ensured."""
    settings = get_settings()
    client = get_client(uri=settings.mongodb_uri)
    topology = detect_topology(client, uri=settings.mongodb_uri)
    if topology == "disconnected":
        pytest.fail(
            f"MongoDB is not reachable at {settings.masked_uri!r}. "
            "Start local MongoDB via `bash demo/scripts/local_mongo.sh start`."
        )

    database = get_db(db_name=settings.demo_db, uri=settings.mongodb_uri)
    ensure_indexes(database)

    # Ensure seeded state (if_empty=True fast path when already seeded; top up if below 250k)
    seed_database(count=250_000, drop=False, if_empty=True)
    if database["user_campaigns"].count_documents({}) < 250_000:
        seed_database(count=250_000, drop=False, if_empty=False)

    return database


@pytest.fixture(scope="session")
def client(db) -> TestClient:
    """Return a FastAPI TestClient backed by the seeded demo database."""
    with TestClient(web_app.app) as test_client:
        yield test_client
