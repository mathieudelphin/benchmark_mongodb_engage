"""Configuration & path resolution for Nexthink Engage / Spark MongoDB Demo."""

from __future__ import annotations

import os
import re
import threading
from functools import lru_cache
from pathlib import Path

from dotenv import load_dotenv
from pydantic import BaseModel

DEMO_DIR = Path(__file__).resolve().parent.parent
ENV_FILE = DEMO_DIR / ".env"
STATIC_DIR = DEMO_DIR / "static"
CRITIQUE_FILE = DEMO_DIR / "CRITIQUE_AND_DESIGN.md"

_URI_USERINFO_RE = re.compile(r"^(mongodb(?:\+srv)?://)([^/?#]+)@([^/?#]+.*)$")


def mask_mongodb_uri(uri: str) -> str:
    """Mask userinfo credentials in a MongoDB connection string for safe display."""
    if not uri:
        return ""
    match = _URI_USERINFO_RE.match(uri.strip())
    if not match:
        return uri.strip()
    scheme, _userinfo, rest = match.groups()
    return f"{scheme}***@{rest}"


def is_atlas_uri(uri: str) -> bool:
    """Return True when the URI targets MongoDB Atlas."""
    normalized = uri.strip().lower()
    return normalized.startswith("mongodb+srv://") or ".mongodb.net" in normalized


class Settings(BaseModel):
    mongodb_uri: str = "mongodb://localhost:27017/?directConnection=true"
    demo_db: str = "engage_campaigns_demo"
    demo_port: int = 8080
    demo_dir: Path = DEMO_DIR
    static_dir: Path = STATIC_DIR
    critique_file: Path = CRITIQUE_FILE

    @property
    def masked_uri(self) -> str:
        return mask_mongodb_uri(self.mongodb_uri)

    @property
    def is_atlas(self) -> bool:
        return is_atlas_uri(self.mongodb_uri)


def load_settings(*, override_env: bool = False) -> Settings:
    """Load settings from demo/.env (if present) and process environment."""
    if ENV_FILE.exists():
        load_dotenv(dotenv_path=ENV_FILE, override=override_env)

    uri = os.environ.get("MONGODB_URI", "mongodb://localhost:27017/?directConnection=true").strip()
    db_name = os.environ.get("DEMO_DB", "engage_campaigns_demo").strip() or "engage_campaigns_demo"
    port_raw = os.environ.get("DEMO_PORT", "8080").strip()
    try:
        port = int(port_raw)
    except ValueError:
        port = 8080

    return Settings(
        mongodb_uri=uri,
        demo_db=db_name,
        demo_port=port,
    )


_runtime_lock = threading.Lock()
_runtime_settings: Settings | None = None


@lru_cache(maxsize=1)
def _load_cached_env_settings() -> Settings:
    return load_settings()


def get_settings() -> Settings:
    """Return active Settings (runtime cluster override if set, else env/.env)."""
    with _runtime_lock:
        if _runtime_settings is not None:
            return _runtime_settings
    return _load_cached_env_settings()


def set_runtime_connection(uri: str, db_name: str | None = None) -> Settings:
    """Switch the active MongoDB URI (and optional database name) in memory at runtime."""
    global _runtime_settings
    cleaned_uri = uri.strip()
    if not cleaned_uri.startswith(("mongodb://", "mongodb+srv://")):
        raise ValueError("MongoDB URI must start with mongodb:// or mongodb+srv://")

    base = _load_cached_env_settings()
    cleaned_db = (db_name or "").strip() or base.demo_db
    new_settings = Settings(
        mongodb_uri=cleaned_uri,
        demo_db=cleaned_db,
        demo_port=base.demo_port,
    )
    with _runtime_lock:
        _runtime_settings = new_settings
    return new_settings


def reset_runtime_connection() -> Settings:
    """Clear any runtime cluster override and revert to environment/.env settings."""
    global _runtime_settings
    with _runtime_lock:
        _runtime_settings = None
    return _load_cached_env_settings()


def reload_settings(*, override_env: bool = True) -> Settings:
    """Clear settings cache and reload from environment/.env."""
    global _runtime_settings
    with _runtime_lock:
        _runtime_settings = None
    _load_cached_env_settings.cache_clear()
    if override_env and ENV_FILE.exists():
        load_dotenv(dotenv_path=ENV_FILE, override=True)
    return get_settings()
