"""Load an entries.yaml (e.g. one of hydrowf-tools' dev seed files) into the registry, as the platform's.

    python -m hydrowf_registry.seed entries.yaml [--group ciroh --group usu-hydrology ...]

Brings the database to the latest schema first (Alembic), so seeding a fresh database is safe before the
service ever starts. Every entry is published public, by the platform (owner `hydrowf`); its ids are under the
`hydrowf/` namespace, which belongs to the tool-authors group: tool authors publish the next versions through
the API.

`--group` reserves Keycloak groups' namespaces before any user can take the same name as their username
(design hydrowf-core namespaces.md 4): run it with every group that will publish.

Datatypes go first, then data, schemas, configs, tools and pipelines, since each is checked against what is
already stored.
Seeding again is safe: a version stored with the same content is skipped, whatever its labels (edited in place,
hydrowf-core labels.md: the stored ones stay); one stored with different content is an error (versions are
immutable: bump the version in the file instead).
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml
from alembic import command
from alembic.config import Config
from sqlalchemy import Engine

from hydrowf_core.models import ENTRIES, ConfigSchema, DataSource, DataType, Entry, Tool
from hydrowf_core.models import Config as ConfigEntry      # Config is alembic's here
from hydrowf_core.models.entries import Visibility

from hydrowf_registry.db import engine_from_env
from hydrowf_registry.store import ENTRY, LABELS, Duplicate, NotAllowed, Publisher, Store, Stored

PLATFORM = Publisher("hydrowf", frozenset({"tool-authors"}))    # not a Keycloak user: the platform itself


def migrate(engine: Engine) -> None:
    """`alembic upgrade head` on `engine`, without needing alembic.ini in the working directory."""
    config = Config()
    config.set_main_option("script_location", "hydrowf_registry:migrations")
    with engine.begin() as connection:
        config.attributes["connection"] = connection
        command.upgrade(config, "head")


def order(entry: Entry) -> int:
    # a schema first: a datatype or a tool names one, and a config follows one
    for rank, kind in enumerate((ConfigSchema, DataType, DataSource, ConfigEntry, Tool)):
        if isinstance(entry, kind):
            return rank
    return 5                                   # a pipeline


def same(stored: Stored | None, entry: Entry) -> bool:
    """Whether a stored entry is `entry`, as the current core reads both: a field a newer core added with a
    default doesn't make an unchanged entry look changed. Labels are left out: their owners edit them in place
    (Store.edit), and the stored ones are kept."""
    if stored is None:
        return False
    try:
        model = ENTRY.validate_python(stored.body)
    except ValueError:                     # stored by a core whose models no longer read it
        return False
    return model == entry.model_copy(update={name: getattr(model, name) for name in LABELS})


def seed(store: Store, entries: list[Entry]) -> tuple[list[str], list[str]]:
    """(added, skipped) as id@version; ValueError for a stored version whose content differs."""
    added, skipped = [], []
    for entry in sorted(entries, key=order):
        public = entry.model_copy(update={"visibility": Visibility.PUBLIC, "owner": PLATFORM.sub})
        key = f"{entry.id}@{entry.version}"
        try:
            store.add(public, PLATFORM)            # under hydrowf/: the platform's namespace
            added.append(key)
        except NotAllowed as err:
            raise ValueError(f"{entry.id}: the platform can't publish it: {err}") from None
        except Duplicate:
            if not same(store.get(entry.id, entry.version, PLATFORM.sub), public):
                raise ValueError(f"{key} is stored with different content; bump its version") from None
            skipped.append(key)
    return added, skipped


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("file", type=Path)
    parser.add_argument("--group", action="append", default=[],
                        help="a Keycloak group whose namespace to reserve (repeat for several)")
    args = parser.parse_args(argv)
    engine = engine_from_env()
    migrate(engine)
    store = Store(engine)
    reserved = [group for group in args.group if store.reserve_group(group)]
    print(f"groups reserved {len(reserved)}: {' '.join(reserved) or '-'}")
    added, skipped = seed(store, ENTRIES.validate_python(yaml.safe_load(args.file.read_text())))
    print(f"added {len(added)}: {' '.join(added) or '-'}")
    print(f"already there {len(skipped)}: {' '.join(skipped) or '-'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
