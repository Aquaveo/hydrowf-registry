"""Where entries are stored: `namespaces` (whose each namespace is), `entry_ids` (each id's kind), `entries` (one
row per version) and `entry_edits` (each change of a version's labels).

    engine = engine_from_env()       # DATABASE_URL; SQLite in the working directory without it

SQLite for local development, Postgres on a cluster (DATABASE_URL=postgresql+psycopg://...). The
schema is created and changed by Alembic (migrations/, `alembic upgrade head`); `create_schema` is for
tests only. Rows are never updated, except to withdraw a version (withdrawn_at) or to edit its labels (title,
description and tags in its body, each change logged in entry_edits; hydrowf-core design labels.md): what a run
reads of an entry version is immutable, and so is whose a namespace is.
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

from sqlalchemy import JSON, Column, DateTime, Engine, ForeignKey, Integer, MetaData, String, Table, create_engine

DEFAULT_URL = "sqlite:///registry.db"
MAX_VERSION = 32                         # characters: core's SemVer max_length, which the models enforce


def now() -> datetime:
    return datetime.now(timezone.utc)


metadata = MetaData()

# A namespace (the part of an entry id before "/", design namespaces.md) belongs to whoever first published under
# it: the platform (`hydrowf`, the tool-authors group), a Keycloak group (its members), or a user (their
# Keycloak `sub`, whose username it is). It is never reassigned: a group can't take a user's name, nor a user a
# group's, and a username given to someone else later doesn't bring the namespace with it.
namespaces = Table(
    "namespaces", metadata,
    Column("name", String(39), primary_key=True),       # core's Namespace: at most 39 characters
    Column("kind", String(16), nullable=False),          # platform, group, user
    Column("sub", String(255)),                          # user: the Keycloak sub it belongs to
    Column("group_name", String(255)),                   # group (and platform): the Keycloak group
    Column("created_at", DateTime(timezone=True), nullable=False, default=now),
)

# An id's first version fixes its kind for good (a datatype stays a datatype). Who may publish new versions
# is its namespace's owners. The primary key makes the database decide which first version won.
entry_ids = Table(
    "entry_ids", metadata,
    Column("id", String(103), primary_key=True),         # EntryId: <namespace>/<name>, at most 103 characters
    Column("kind", String(16), nullable=False),          # tool, datatype, data, schema, config, pipeline
    Column("created_at", DateTime(timezone=True), nullable=False, default=now),
)

entries = Table(
    "entries", metadata,
    Column("id", String(103), ForeignKey("entry_ids.id"), primary_key=True),
    Column("version", String(MAX_VERSION), primary_key=True),
    Column("kind", String(16), nullable=False),
    Column("owner", String(255), nullable=False),        # the Keycloak sub that published this version
    Column("visibility", String(16), nullable=False),    # owner, group, public
    Column("created_at", DateTime(timezone=True), nullable=False, default=now),
    Column("body", JSON, nullable=False),                # the entry, as hydrowf_core.models dumps it
    # when its owner withdrew it: left out of listings and new references, its body kept
    Column("withdrawn_at", DateTime(timezone=True)),
)

# One row per version whose labels an edit changed: who, when, and the labels it set, before and after. Only
# appended; nothing reads it over HTTP yet.
entry_edits = Table(
    "entry_edits", metadata,
    Column("n", Integer, primary_key=True, autoincrement=True),
    Column("id", String(103), nullable=False),
    Column("version", String(MAX_VERSION), nullable=False),
    Column("edited_by", String(255), nullable=False),    # the Keycloak sub that edited
    Column("edited_at", DateTime(timezone=True), nullable=False, default=now),
    Column("old", JSON, nullable=False),                 # {label: value} before, for the labels the edit set
    Column("new", JSON, nullable=False),                 # ... and after
)


def engine_from_env(environ: dict | None = None) -> Engine:
    environ = os.environ if environ is None else environ
    return create_engine(environ.get("DATABASE_URL") or DEFAULT_URL)


def create_schema(engine: Engine) -> None:
    """The tables, for tests. Real databases get them from Alembic (`alembic upgrade head`)."""
    metadata.create_all(engine)
