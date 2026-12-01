"""Reading and adding legos, with the rules every caller gets.

    store = Store(engine)
    store.visible(caller_sub)                         # the legos (as stored JSON) a caller may see
    store.get("ngiab-run", "2.1.0", caller_sub)       # Stored(body, withdrawn_at), or None
    store.add(lego, Publisher(sub, groups), owner_group=None)   # the stored lego, or an error below
    store.withdraw("my-run", "1.0.0", Publisher(sub, groups))   # a data version: its id's owners, who may publish there

Visibility: a caller sees public legos and their own. `group` counts as `owner` until groups can share.
Someone else's private lego reads as missing, the same as one that doesn't exist. Reads return the
JSON stored at publish time without validating it again, so a later, stricter hydrowf-core can't make
old rows unreadable.

Ids: the first version of an id claims it (lego_ids) for its publisher, or for `owner_group` when given
(the publisher must be in it), and fixes its kind. New versions come from that publisher, or from any
member of the owner group; the kind can't change. NotAllowed otherwise.

Versions are immutable: an existing (id, version) is Duplicate, told only to the id's owners (anyone else
gets NotAllowed first, so private versions can't be probed).

Checks: the lego is validated against the legos it references (a tool's datatypes, a data lego's datatype,
a pipeline's tools, data and the datatypes they carry), looked up among those its publisher can see; a
public lego only among public legos, so a public lego never depends on a private one. Only the problems
the new lego brings are Invalid.

Withdrawn: the owners of a data lego's id may withdraw a version, if they may also publish where its bytes
are (publish_problem: never another user's users/<sub>/). It is left out of listings and of what
new legos may reference; reading it by id and version still answers, with when it was withdrawn.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import NamedTuple

from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, Engine, insert, or_, select, tuple_, update
from sqlalchemy.exc import DataError, IntegrityError

from hydrowf_core.models import DataLego, DataSource, Lego, Pipeline, ToolLego
from hydrowf_core.models.lego import Visibility
from hydrowf_core.registry import check

from hydrowf_registry.db import lego_ids, legos, now

LOGGER = logging.getLogger(__name__)
LEGO = TypeAdapter(Lego)
TOOL_AUTHORS = "tool-authors"             # the Keycloak group that deploys tools and platform data


@dataclass(frozen=True)
class Publisher:
    sub: str                              # the Keycloak user id
    groups: frozenset[str] = frozenset()


def publish_problem(lego: Lego, caller: Publisher) -> str | None:
    """Why `caller` may not publish `lego` at all, or None (design user-data.md 6.1). Tools deploy code for
    everyone: tool-authors. A data lego's `location` is a read capability (Argo stages hosted data with the
    cluster's credentials), so the rule for data follows where its bytes are: a URL, anyone (someone else
    hosts it); users/<sub>/, only that user (tool-authors too); platform/ or Iceberg tables, tool-authors.
    A datatype stores nothing and a pipeline only wires existing legos: anyone. Whose id it is comes after,
    in the store."""
    author = TOOL_AUTHORS in caller.groups
    if isinstance(lego, ToolLego):
        return None if author else f"publishing a tool needs the {TOOL_AUTHORS} group"
    if not isinstance(lego, DataLego) or lego.url is not None:
        return None                       # a datatype, a pipeline, someone else's public URL
    if lego.tables is not None:
        return None if author else f"publishing Iceberg tables needs the {TOOL_AUTHORS} group"
    if lego.location.startswith("users/"):
        owner = lego.location.split("/")[1]      # hosted_key: users/<sub>/{data,runs}/… has a <sub>
        return None if owner == caller.sub else "a location under users/<sub>/ is that user's alone"
    return None if author else f"publishing platform data needs the {TOOL_AUTHORS} group"


class Stored(NamedTuple):
    body: dict                            # the lego as published
    withdrawn_at: datetime | None         # when its owner withdrew it (data only)


class Duplicate(Exception):
    """This (id, version) exists: versions are immutable, a change is a new version (409)."""


class NotAllowed(Exception):
    """The id belongs to someone else, or the owner group isn't the publisher's (403)."""


class NotFound(Exception):
    """No such lego the caller may see (404)."""


class Invalid(Exception):
    """The lego doesn't fit: its problems, each a sentence (422)."""

    def __init__(self, problems: list[str]):
        super().__init__("; ".join(problems))
        self.problems = problems


def version_key(version: str) -> tuple:
    """SemVer order (0.10.0 after 0.9.0); anything unexpected sorts last instead of failing the read."""
    try:
        return (0, tuple(int(part) for part in version.split(".")))
    except ValueError:
        return (1, version)


def references(lego: Lego) -> tuple[set[tuple[str, str]], set[str]]:
    """The (id, version) keys and the datatype ids `lego` points at: what check() needs besides the lego."""
    keys: set[tuple[str, str]] = set()
    datatype_ids: set[str] = set()
    if isinstance(lego, ToolLego):              # a port's datatype, or the formats an output can write
        datatype_ids = {data for port in lego.inputs + lego.outputs for data in port.choices}
    elif isinstance(lego, DataLego):
        keys.add(lego.type.key())
    elif isinstance(lego, Pipeline):
        for step in lego.steps:
            keys.add(step.tool.key())
            keys |= {src.data.key() for src in step.inputs.values() if isinstance(src, DataSource)}
    return keys, datatype_ids


class Store:
    def __init__(self, engine: Engine):
        self.engine = engine

    @staticmethod
    def _visible_to(caller: str | None):
        public = legos.c.visibility == Visibility.PUBLIC.value
        return or_(public, legos.c.owner == caller) if caller else public

    @staticmethod
    def _listed(caller: str | None):
        """What `caller` may see and nobody withdrew: listings, and what a new lego may reference."""
        return Store._visible_to(caller) & legos.c.withdrawn_at.is_(None)

    def visible(self, caller: str | None, kind: str | None = None, id: str | None = None) -> list[dict]:
        """The stored legos `caller` may see, not withdrawn, by id then version (oldest first)."""
        query = select(legos.c.id, legos.c.version, legos.c.body).where(self._listed(caller))
        if kind:
            query = query.where(legos.c.kind == kind)
        if id:
            query = query.where(legos.c.id == id)
        with self.engine.connect() as conn:
            rows = conn.execute(query).all()
        return [row.body for row in sorted(rows, key=lambda row: (row.id, version_key(row.version)))]

    def get(self, id: str, version: str, caller: str | None) -> Stored | None:
        """The stored lego and when it was withdrawn (None if it wasn't), if `caller` may see it."""
        query = select(legos.c.body, legos.c.withdrawn_at).where(
            legos.c.id == id, legos.c.version == version, self._visible_to(caller))
        with self.engine.connect() as conn:
            row = conn.execute(query).first()
        if row is None:
            return None
        withdrawn = row.withdrawn_at        # SQLite gives back no zone; it was stored as UTC
        if withdrawn is not None and withdrawn.tzinfo is None:
            withdrawn = withdrawn.replace(tzinfo=timezone.utc)
        return Stored(row.body, withdrawn)

    def withdraw(self, id: str, version: str, by: Publisher) -> None:
        """Withdraw a data version: its id's owners only, and only one who may publish where its bytes are
        (publish_problem: a group member can't withdraw a version stored under another user's users/<sub>/,
        whose bytes hydrowf-ogc then deletes). NotFound for a lego they can't see, NotAllowed for anyone else
        who can, Invalid for a lego that isn't data. Withdrawing it again changes nothing. A pipeline
        published while this commits may still name the version; running it is refused (hydrowf-ogc)."""
        with self.engine.begin() as conn:
            row = conn.execute(select(legos.c.kind, legos.c.body, legos.c.owner.label("published_by"),
                                      lego_ids.c.owner, lego_ids.c.owner_group)
                               .join(lego_ids, lego_ids.c.id == legos.c.id)
                               .where(legos.c.id == id, legos.c.version == version,
                                      self._visible_to(by.sub))).first()
            if row is None:
                raise NotFound(f"no lego {id}@{version}")
            if not (row.owner_group in by.groups if row.owner_group else row.owner == by.sub):
                raise NotAllowed(f"{id} belongs to someone else; only its owners withdraw its versions")
            if row.kind != "data":
                raise Invalid([f"{id} is a {row.kind} lego; only data versions are withdrawn"])
            try:
                problem = publish_problem(LEGO.validate_python(row.body), by)
            except ValidationError:                 # stored by an older core: its owner alone
                problem = None if row.published_by == by.sub else "this version was published by someone else"
            if problem:
                raise NotAllowed(f"you may not withdraw {id}@{version}: {problem}")
            conn.execute(update(legos).where(legos.c.id == id, legos.c.version == version,
                                             legos.c.withdrawn_at.is_(None)).values(withdrawn_at=now()))

    def _referenced(self, conn: Connection, lego: Lego, sub: str) -> list[Lego]:
        """The legos `lego` references that it may use: public ones for a public lego, else also `sub`'s.
        A pipeline's also include the datatypes its tools carry (whether a link may be read in place depends
        on how the datatype stores it: check_pipeline's linked_read_problem) and its data legos' datatypes."""
        keys, datatype_ids = references(lego)
        caller = None if lego.visibility == Visibility.PUBLIC else sub
        found = self._load(conn, keys, datatype_ids, caller)
        if isinstance(lego, Pipeline):
            carried = {data for tool in found if isinstance(tool, ToolLego)
                       for port in tool.inputs + tool.outputs for data in port.choices}
            types = {data.type.key() for data in found if isinstance(data, DataLego)}
            found += self._load(conn, types - keys, carried - datatype_ids, caller)
        return found

    def _load(self, conn: Connection, keys: set[tuple[str, str]], datatype_ids: set[str],
              caller: str | None) -> list[Lego]:
        """The legos at `keys` and every version of the datatypes `datatype_ids` that `caller` may see and
        nobody withdrew."""
        if not keys and not datatype_ids:
            return []
        wanted = []
        if keys:
            wanted.append(tuple_(legos.c.id, legos.c.version).in_(list(keys)))
        if datatype_ids:
            wanted.append(legos.c.id.in_(list(datatype_ids)) & (legos.c.kind == "datatype"))
        query = select(legos.c.body).where(or_(*wanted), self._listed(caller))
        found = []
        for body in conn.scalars(query):
            try:
                found.append(LEGO.validate_python(body))
            except ValidationError as err:             # stored by an older core: unusable, not fatal
                LOGGER.warning("lego %s@%s no longer validates: %s", body.get("id"), body.get("version"), err)
        return found

    def _claim(self, conn: Connection, lego: Lego, by: Publisher, owner_group: str | None) -> None:
        """Claim `lego.id` for `by` (or `owner_group`) if it is new; else check `by` may add a version."""
        row = conn.execute(select(lego_ids).where(lego_ids.c.id == lego.id)).mappings().first()
        if row is None:
            if owner_group and owner_group not in by.groups:
                raise NotAllowed(f"you are not in the group {owner_group!r}")
            conn.execute(insert(lego_ids).values(id=lego.id, kind=lego.kind, owner=by.sub, owner_group=owner_group))
            return
        allowed = row["owner_group"] in by.groups if row["owner_group"] else row["owner"] == by.sub
        if not allowed:                   # first: a non-owner learns nothing more about the id
            raise NotAllowed(f"{lego.id} belongs to someone else; only its owners publish new versions")
        if owner_group and owner_group != row["owner_group"]:
            raise Invalid([f"{lego.id}'s owner is set by its first version; owner_group can't change"])
        if row["kind"] != lego.kind:
            raise Invalid([f"{lego.id} is a {row['kind']} lego; a new version can't change its kind"])

    def add(self, lego: Lego, by: Publisher, owner_group: str | None = None) -> Lego:
        lego = lego.model_copy(update={"owner": by.sub})
        key = f"{lego.id}@{lego.version}"
        try:
            with self.engine.begin() as conn:            # one transaction: the claim and the version together
                self._claim(conn, lego, by, owner_group)  # first: a non-owner can't probe which versions exist
                if conn.scalar(select(legos.c.id).where(legos.c.id == lego.id, legos.c.version == lego.version)):
                    raise Duplicate(f"{key} exists; publish a new version")
                referenced = self._referenced(conn, lego, by.sub)
                before = set(check(referenced))
                problems = [p for p in check(referenced + [lego]) if p not in before]
                if problems:
                    raise Invalid(problems)
                conn.execute(insert(legos).values(
                    id=lego.id, version=lego.version, kind=lego.kind, owner=by.sub,
                    visibility=lego.visibility.value, body=lego.model_dump(mode="json")))
        except IntegrityError as err:      # a concurrent publish took this id or version first
            raise Duplicate(f"{key} (or its id) was just taken; try again") from err
        except DataError as err:           # a value the database won't hold; its own words stay in the log
            LOGGER.warning("publishing %s: %s", key, err.orig)
            raise Invalid(["a value is too long for the registry's database"]) from err
        return lego
