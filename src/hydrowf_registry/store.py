"""Reading and adding legos, with the rules every caller gets.

    store = Store(engine)
    store.visible(caller_sub)                         # the legos (as stored JSON) a caller may see
    store.get("hydrowf/ngiab-run", "2.1.0", caller_sub)   # Stored(body, withdrawn_at), or None
    store.add(lego, Publisher(sub, groups, username))     # the stored lego, or an error below
    store.withdraw("alice/my-run", "1.0.0", publisher)    # a data version: its namespace's owners, who may publish

Visibility: a caller sees public legos and their own. `group` counts as `owner` until groups can share.
Someone else's private lego reads as missing, the same as one that doesn't exist. Reads return the
JSON stored at publish time without validating it again, so a later, stricter hydrowf-core can't make
old rows unreadable.

Namespaces (design hydrowf-core namespaces.md): an id is <namespace>/<name>, and the namespace says who may
publish it: `hydrowf`, the tool-authors group; a top-level Keycloak group, its members; a username, that user.
The first publish under a namespace records whose it is (the namespaces table), and it is never reassigned.
An id's first version fixes its kind (lego_ids); the kind can't change. NotAllowed otherwise.

Versions are immutable: an existing (id, version) is Duplicate, told only to the namespace's owners (anyone
else gets NotAllowed first, so private versions can't be probed).

Checks: the lego is validated against the legos it references (a tool's datatypes, a data lego's datatype,
a pipeline's tools, data and the datatypes they carry), looked up among those its publisher can see; a
public lego only among public legos, so a public lego never depends on a private one. Only the problems
the new lego brings are Invalid.

Withdrawn: the owners of a data lego's namespace may withdraw a version, if they may also publish where its
bytes are (publish_problem: never another user's users/<sub>/). It is left out of listings and of what
new legos may reference; reading it by id and version still answers, with when it was withdrawn.
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import NamedTuple

from pydantic import TypeAdapter, ValidationError
from sqlalchemy import Connection, Engine, insert, or_, select, tuple_, update
from sqlalchemy.exc import DataError, IntegrityError

from hydrowf_core.models import DataLego, DataSource, Lego, Pipeline, ToolLego
from hydrowf_core.models.lego import NAMESPACE, RESERVED_NAMESPACES, Visibility, namespace_of
from hydrowf_core.registry import check

from hydrowf_registry.db import lego_ids, legos, namespaces, now

LOGGER = logging.getLogger(__name__)
LEGO = TypeAdapter(Lego)
TOOL_AUTHORS = "tool-authors"             # the Keycloak group that deploys tools and platform data
PLATFORM_NAMESPACE = "hydrowf"            # the platform's namespace: tool-authors publish under it
NAMESPACE_RULE = re.compile(NAMESPACE)


@dataclass(frozen=True)
class Publisher:
    sub: str                              # the Keycloak user id
    groups: frozenset[str] = frozenset()
    username: str | None = None           # the token's preferred_username: the user's own namespace

    @property
    def own_namespace(self) -> str | None:
        """The namespace that is the user's own: their username, lower-cased, when it can be one (not an
        e-mail address, not reserved, not the platform's)."""
        name = self.username.lower() if self.username and self.username.isascii() else ""   # no Unicode folds
        ok = NAMESPACE_RULE.fullmatch(name) and name not in RESERVED_NAMESPACES and name != PLATFORM_NAMESPACE
        return name if ok else None

    @property
    def group_namespaces(self) -> frozenset[str]:
        """The namespaces of the user's top-level groups (subgroups give none)."""
        return frozenset(g for g in self.groups if "/" not in g and NAMESPACE_RULE.fullmatch(g))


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


def catalog_problem(lego: Lego) -> str | None:
    """Why public data can't be published as it is, or None: public data with bytes (a `location`) or a `url`
    is a STAC Item, found by time, so it says when it is (extent.start_datetime and end_datetime: the period it
    covers). Iceberg tables aren't Items. hydrowf-ogc fills `extent` from the data's manifest when it publishes
    an upload or a kept output. Checked at publish only: stored versions are as they were published. It
    depends on the body alone (nothing stored), so it may come before the namespace and duplicate checks."""
    if not isinstance(lego, DataLego) or lego.visibility != Visibility.PUBLIC or lego.tables is not None:
        return None
    if lego.extent is None or lego.extent.start_datetime is None:
        return ("public data says when it is, so the catalog can find it: extent.start_datetime and "
                "extent.end_datetime, the period it covers (a static dataset: its release, as both)")
    return None


class Stored(NamedTuple):
    body: dict                            # the lego as published
    withdrawn_at: datetime | None         # when its owner withdrew it (data only)


class Duplicate(Exception):
    """This (id, version) exists: versions are immutable, a change is a new version (409)."""


class NotAllowed(Exception):
    """The namespace belongs to someone else, or the lego is of a kind or place the caller may not publish (403)."""


class NotFound(Exception):
    """No such lego the caller may see (404)."""


class Invalid(Exception):
    """The lego doesn't fit: its problems, each a sentence (422)."""

    def __init__(self, problems: list[str]):
        super().__init__("; ".join(problems))
        self.problems = problems


def platform_tool_problem(lego: Lego) -> str | None:
    """Why a public tool may not name the datatypes it names: only its own namespace's or the platform's, so
    nobody else decides how a public tool's outputs are stored (render uses a datatype's newest version, which
    only its namespace's owners publish). design namespaces.md 4."""
    if not isinstance(lego, ToolLego) or lego.visibility != Visibility.PUBLIC:
        return None
    allowed = {namespace_of(lego.id), PLATFORM_NAMESPACE}
    foreign = sorted({d for port in lego.inputs + lego.outputs for d in port.choices
                      if namespace_of(d) not in allowed})
    if foreign:
        return (f"tool {lego.id}: a public tool names datatypes of its own namespace or {PLATFORM_NAMESPACE}/ "
                f"only, not {', '.join(foreign)}")
    return None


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

    def visible(self, caller: str | None, kind: str | None = None, id: str | None = None,
                namespace: str | None = None) -> list[dict]:
        """The stored legos `caller` may see, not withdrawn, by id then version (oldest first)."""
        query = select(legos.c.id, legos.c.version, legos.c.body).where(self._listed(caller))
        if kind:
            query = query.where(legos.c.kind == kind)
        if id:
            query = query.where(legos.c.id == id)
        if namespace:
            query = query.where(legos.c.id.startswith(f"{namespace}/", autoescape=True))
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
        """Withdraw a data version: its namespace's owners only, and only one who may publish where its bytes are
        (publish_problem: a group member can't withdraw a version stored under another user's users/<sub>/,
        whose bytes hydrowf-ogc then deletes). NotFound for a lego they can't see, NotAllowed for anyone else
        who can, Invalid for a lego that isn't data. Withdrawing it again changes nothing. A pipeline
        published while this commits may still name the version; running it is refused (hydrowf-ogc)."""
        with self.engine.begin() as conn:
            row = conn.execute(select(legos.c.kind, legos.c.body, legos.c.owner.label("published_by"))
                               .where(legos.c.id == id, legos.c.version == version,
                                      self._visible_to(by.sub))).first()
            if row is None:
                raise NotFound(f"no lego {id}@{version}")
            if self._namespace_problem(conn, namespace_of(id), by, record=False):
                raise NotAllowed(f"{namespace_of(id)}/ is someone else's; only its owners withdraw its versions")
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

    def _namespace_problem(self, conn: Connection, namespace: str, by: Publisher, record: bool) -> str | None:
        """Why `by` may not publish under `namespace`, or None. A namespace nobody has used yet is `by`'s to
        take if it is the platform's and they are a tool-author, one of their top-level groups, or their own
        username (a group wins when it is both: one member can't take a group's namespace for themselves);
        with `record`, taking it is written down, and it is never reassigned."""
        row = conn.execute(select(namespaces).where(namespaces.c.name == namespace)).mappings().first()
        if row is not None:
            if row["kind"] == "user":
                return None if row["sub"] == by.sub else f"{namespace}/ is another user's namespace"
            return None if row["group_name"] in by.groups else f"{namespace}/ is the {row['group_name']} group's"
        if namespace == PLATFORM_NAMESPACE:
            kind, values = "platform", {"group_name": TOOL_AUTHORS}
            if TOOL_AUTHORS not in by.groups:
                return f"{namespace}/ is the platform's: publishing under it needs the {TOOL_AUTHORS} group"
        elif namespace in by.group_namespaces:
            kind, values = "group", {"group_name": namespace}
        elif namespace == by.own_namespace:
            kind, values = "user", {"sub": by.sub}
        else:
            own = by.own_namespace
            why = (f" (yours is {own}/)" if own else
                   " (your token carries no preferred_username: the profile scope)" if by.username is None else
                   " (your username can't be a namespace)")
            return f"{namespace}/ is neither your username nor one of your groups{why}"
        if record:
            conn.execute(insert(namespaces).values(name=namespace, kind=kind, **values))
        return None

    def reserve_group(self, group: str) -> bool:
        """Record `group`'s namespace as the Keycloak group's before anyone publishes under it, so no user whose
        username is the same name can take it first. True when recorded now, False when it already was the
        group's; ValueError for a name that can't be a group namespace or is already someone else's."""
        if not NAMESPACE_RULE.fullmatch(group) or group in RESERVED_NAMESPACES or group == PLATFORM_NAMESPACE:
            raise ValueError(f"{group!r} can't be a group's namespace")
        try:
            with self.engine.begin() as conn:
                row = conn.execute(select(namespaces).where(namespaces.c.name == group)).mappings().first()
                if row is None:
                    conn.execute(insert(namespaces).values(name=group, kind="group", group_name=group))
                    return True
        except IntegrityError:             # a first publish under it committed in between: ask again
            return self.reserve_group(group)
        if row["kind"] == "group" and row["group_name"] == group:
            return False
        raise ValueError(f"{group}/ is already recorded as {row['kind']} "
                         f"{row['sub'] or row['group_name']}'s; reassign it by hand (README)")

    def _claim(self, conn: Connection, lego: Lego, by: Publisher) -> None:
        """Check `by` may publish under `lego.id`'s namespace (recording it the first time), then that a new
        version keeps the id's kind (fixed by its first version)."""
        if problem := self._namespace_problem(conn, namespace_of(lego.id), by, record=True):
            raise NotAllowed(problem)      # first: a non-owner learns nothing more about the id
        row = conn.execute(select(lego_ids).where(lego_ids.c.id == lego.id)).mappings().first()
        if row is None:
            conn.execute(insert(lego_ids).values(id=lego.id, kind=lego.kind))
        elif row["kind"] != lego.kind:
            raise Invalid([f"{lego.id} is a {row['kind']} lego; a new version can't change its kind"])

    def add(self, lego: Lego, by: Publisher) -> Lego:
        lego = lego.model_copy(update={"owner": by.sub})
        key = f"{lego.id}@{lego.version}"
        try:
            with self.engine.begin() as conn:            # one transaction: the claim and the version together
                self._claim(conn, lego, by)              # first: a non-owner can't probe which versions exist
                if conn.scalar(select(legos.c.id).where(legos.c.id == lego.id, legos.c.version == lego.version)):
                    raise Duplicate(f"{key} exists; publish a new version")
                if problem := platform_tool_problem(lego):
                    raise Invalid([problem])
                referenced = self._referenced(conn, lego, by.sub)
                before = set(check(referenced))
                problems = [p for p in check(referenced + [lego]) if p not in before]
                if problems:
                    raise Invalid(problems)
                conn.execute(insert(legos).values(
                    id=lego.id, version=lego.version, kind=lego.kind, owner=by.sub,
                    visibility=lego.visibility.value, body=lego.model_dump(mode="json")))
        except IntegrityError as err:      # a concurrent publish took this id or version first
            raise Duplicate(f"{key}, its id or its namespace was just taken; try again") from err
        except DataError as err:           # a value the database won't hold; its own words stay in the log
            LOGGER.warning("publishing %s: %s", key, err.orig)
            raise Invalid(["a value is too long for the registry's database"]) from err
        return lego
