"""Reading and adding entries, with the rules every caller gets.

    store = Store(engine)
    store.visible(caller_sub)                         # the entries (as stored JSON) a caller may see
    store.get("example/run", "2.1.0", caller_sub)         # Stored(body, withdrawn_at), or None
    store.add(entry, Publisher(sub, groups, username))     # the stored entry, or an error below
    store.withdraw("alice/my-run", "1.0.0", publisher)    # any version: its namespace's owners, once unused
    store.edit("alice/my-run", {"title": "Basin"}, {"title": "Basn"}, publisher)   # labels, every live version

Visibility: a caller sees public entries and their own. `group` counts as `owner` until groups can share.
Someone else's private entry reads as missing, the same as one that doesn't exist. Reads return the
JSON stored at publish time without validating it again, so a later, stricter hydrowf-core can't make
old rows unreadable.

Namespaces (design hydrowf-core namespaces.md): an id is <namespace>/<name>, and the namespace says who may
publish it: `hydrowf`, the tool-authors group; a top-level Keycloak group, its members; a username, that user.
The first publish under a namespace records whose it is (the namespaces table), and it is never reassigned.
An id's first version fixes its kind (entry_ids); the kind can't change. NotAllowed otherwise.

Versions are immutable: an existing (id, version) is Duplicate, told only to the namespace's owners (anyone
else gets NotAllowed first, so private versions can't be probed). Their labels are the exception.

Labels (design hydrowf-core labels.md): title, description and tags, which nothing a run reads. The namespace's
owners may change them in place (a tool's: tool-authors too), on every version of the entry they can see and
nobody withdrew, given the labels they saw (`was`, compared with the newest version's: Stale when someone
changed them in between). Only those keys of each stored body change, checked with core's own rules for them,
so a version an older core stored is relabelled too. Each changed version gets a row in entry_edits.

Checks: the entry is validated against the entries it references (a tool's datatypes and schemas, a data source's
datatype, a config's schema, a pipeline's tools, data, configs, its config inputs' schemas and the datatypes they
carry), looked up among those its publisher can see; a public entry only among public entries, so a public
entry never depends on a private one. Only the problems the new entry brings are Invalid. When a config is
among them, checking runs someone's JSON Schema: it runs in a separate process with a time and memory limit, at
most two at once (hydrowf_registry.isolate), between two short database transactions, so a slow check holds no
connection or lock.

Schemas and configs (design hydrowf-core configs.md 7): anyone may publish them, in a namespace of theirs.

Withdrawn: the owners of a namespace may withdraw any version in it; a data source's only if they may also publish
where its bytes are (publish_problem: never another user's users/<sub>/), any other kind only once no entry
nobody withdrew references it (a pipeline before its tools and configs, a config before its schema). It is left
out of listings and of what new entries may reference; reading it by id and version still answers, with when it
was withdrawn, so past jobs and memo keys that name it still resolve.
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import NamedTuple

from pydantic import ConfigDict, TypeAdapter, ValidationError, create_model
from sqlalchemy import Connection, Engine, insert, or_, select, tuple_, update
from sqlalchemy.exc import DataError, IntegrityError

from hydrowf_core.models import Config, ConfigInput, DataInput, DataSource, DataType, Entry, Pipeline, Tool
from hydrowf_core.models.entries import NAMESPACE, RESERVED_NAMESPACES, EntryBase, Visibility, namespace_of
from hydrowf_core.registry import check

from hydrowf_registry.db import entry_edits, entry_ids, entries, namespaces, now
from hydrowf_registry.isolate import TooCostly, new_problems

LOGGER = logging.getLogger(__name__)
ENTRY = TypeAdapter(Entry)
TOOL_AUTHORS = "tool-authors"             # the Keycloak group that deploys tools and platform data
PLATFORM_NAMESPACE = "hydrowf"            # the platform's namespace: tool-authors publish under it
NAMESPACE_RULE = re.compile(NAMESPACE)
LABELS = ("title", "description", "tags")    # an entry's labels (not a pipeline's `labels` field, its data's names)
# core's own limits for each (lengths, the tag pattern, no repeats), none required: an edit sets any of them
Labels = create_model("Labels", __config__=ConfigDict(extra="forbid", strict=True),
                      **{name: (EntryBase.model_fields[name].rebuild_annotation(), None) for name in LABELS})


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


def publish_problem(entry: Entry, caller: Publisher) -> str | None:
    """Why `caller` may not publish `entry` at all, or None (design user-data.md 6.1). Tools deploy code for
    everyone: tool-authors. A data source's `location` is a read capability (Argo stages hosted data with the
    cluster's credentials), so the rule for data follows where its bytes are: a URL, anyone (someone else
    hosts it); users/<sub>/, only that user (tool-authors too); platform/ or Iceberg tables, tool-authors.
    A datatype stores nothing and a pipeline only wires existing entries: anyone. Whose id it is comes after,
    in the store."""
    author = TOOL_AUTHORS in caller.groups
    if isinstance(entry, Tool):
        return None if author else f"publishing a tool needs the {TOOL_AUTHORS} group"
    if not isinstance(entry, DataSource) or entry.url is not None:
        return None                       # a datatype, a pipeline, someone else's public URL
    if entry.tables is not None:
        return None if author else f"publishing Iceberg tables needs the {TOOL_AUTHORS} group"
    if entry.location.startswith("users/"):
        owner = entry.location.split("/")[1]      # hosted_key: users/<sub>/{data,runs}/… has a <sub>
        return None if owner == caller.sub else "a location under users/<sub>/ is that user's alone"
    return None if author else f"publishing platform data needs the {TOOL_AUTHORS} group"


def catalog_problem(entry: Entry) -> str | None:
    """Why public data can't be published as it is, or None: public data with bytes (a `location`) or a `url`
    is a STAC Item, found by time, so it says when it is (extent.start_datetime and end_datetime: the period it
    covers). Iceberg tables aren't Items. hydrowf-ogc fills `extent` from the data's manifest when it publishes
    an upload or a kept output. Checked at publish only: stored versions are as they were published. It
    depends on the body alone (nothing stored), so it may come before the namespace and duplicate checks."""
    if not isinstance(entry, DataSource) or entry.visibility != Visibility.PUBLIC or entry.tables is not None:
        return None
    if entry.extent is None or entry.extent.start_datetime is None:
        return ("public data says when it is, so the catalog can find it: extent.start_datetime and "
                "extent.end_datetime, the period it covers (a static dataset: its release, as both)")
    return None


class Stored(NamedTuple):
    body: dict                            # the entry as published
    withdrawn_at: datetime | None         # when its owner withdrew it


class Duplicate(Exception):
    """This (id, version) exists: versions are immutable, a change is a new version (409)."""


class NotAllowed(Exception):
    """The namespace belongs to someone else, or the entry is of a kind or place the caller may not publish (403)."""


class NotFound(Exception):
    """No such entry the caller may see (404)."""


class Invalid(Exception):
    """The entry doesn't fit: its problems, each a sentence (422)."""

    def __init__(self, problems: list[str]):
        super().__init__("; ".join(problems))
        self.problems = problems


class Stale(Exception):
    """The labels an edit says it saw (`was`) aren't the newest version's any more: someone changed them (409)."""


def stored_label(body: dict, name: str) -> object:
    """A stored version's label `name`; core's default when an older core stored the body without it (tags),
    None for one without a default (title)."""
    field = EntryBase.model_fields[name]
    return body[name] if name in body else None if field.is_required() else field.get_default(call_default_factory=True)


def platform_tool_problem(entry: Entry) -> str | None:
    """Why a public tool may not name the datatypes or schemas it names: only its own namespace's or the
    platform's, so nobody else decides how a public tool's outputs are stored (render uses a datatype's newest
    version, which only its namespace's owners publish) or what it is fed. design namespaces.md 4, configs.md 7."""
    if not isinstance(entry, Tool) or entry.visibility != Visibility.PUBLIC:
        return None
    allowed = {namespace_of(entry.id), PLATFORM_NAMESPACE}
    params = entry.inputs + entry.outputs
    foreign = sorted({d for param in params for d in param.choices if namespace_of(d) not in allowed})
    if foreign:
        return (f"tool {entry.id}: a public tool names datatypes of its own namespace or {PLATFORM_NAMESPACE}/ "
                f"only, not {', '.join(foreign)}")
    foreign = sorted({ref.id for param in params for ref in param.schemas if namespace_of(ref.id) not in allowed})
    if foreign:
        return (f"tool {entry.id}: a public tool names schemas of its own namespace or {PLATFORM_NAMESPACE}/ "
                f"only, not {', '.join(foreign)}")
    return None


def version_key(version: str) -> tuple:
    """SemVer order (0.10.0 after 0.9.0); anything unexpected sorts last instead of failing the read."""
    try:
        return (0, tuple(int(part) for part in version.split(".")))
    except ValueError:
        return (1, version)


def references(entry: Entry) -> tuple[set[tuple[str, str]], set[str]]:
    """The (id, version) keys and the datatype ids `entry` points at: what check() needs besides the entry."""
    keys: set[tuple[str, str]] = set()
    datatype_ids: set[str] = set()
    if isinstance(entry, Tool):              # a parameter's datatype, or the formats an output can write
        datatype_ids = {data for param in entry.inputs + entry.outputs for data in param.choices}
        keys = {ref.key() for param in entry.inputs for ref in param.schemas}
    elif isinstance(entry, (DataSource, Config)):
        keys.add(entry.type.key())
    elif isinstance(entry, DataType) and entry.config_schema is not None:      # the schema its files hold
        keys.add(entry.config_schema.key())
    elif isinstance(entry, Pipeline):
        keys = {ref.key() for param in entry.inputs for ref in param.schemas}      # config inputs
        for step in entry.steps:
            keys.add(step.tool.key())
            keys |= {src.data.key() for src in step.inputs.values() if isinstance(src, DataInput)}
            keys |= {src.config.key() for src in step.inputs.values() if isinstance(src, ConfigInput)}
    return keys, datatype_ids


class Store:
    def __init__(self, engine: Engine):
        self.engine = engine

    @staticmethod
    def _visible_to(caller: str | None):
        public = entries.c.visibility == Visibility.PUBLIC.value
        return or_(public, entries.c.owner == caller) if caller else public

    @staticmethod
    def _listed(caller: str | None):
        """What `caller` may see and nobody withdrew: listings, and what a new entry may reference."""
        return Store._visible_to(caller) & entries.c.withdrawn_at.is_(None)

    def visible(self, caller: str | None, kind: str | None = None, id: str | None = None,
                namespace: str | None = None) -> list[dict]:
        """The stored entries `caller` may see, not withdrawn, by id then version (oldest first)."""
        query = select(entries.c.id, entries.c.version, entries.c.body).where(self._listed(caller))
        if kind:
            query = query.where(entries.c.kind == kind)
        if id:
            query = query.where(entries.c.id == id)
        if namespace:
            query = query.where(entries.c.id.startswith(f"{namespace}/", autoescape=True))
        with self.engine.connect() as conn:
            rows = conn.execute(query).all()
        return [row.body for row in sorted(rows, key=lambda row: (row.id, version_key(row.version)))]

    def get(self, id: str, version: str, caller: str | None) -> Stored | None:
        """The stored entry and when it was withdrawn (None if it wasn't), if `caller` may see it."""
        query = select(entries.c.body, entries.c.withdrawn_at).where(
            entries.c.id == id, entries.c.version == version, self._visible_to(caller))
        with self.engine.connect() as conn:
            row = conn.execute(query).first()
        if row is None:
            return None
        withdrawn = row.withdrawn_at        # SQLite gives back no zone; it was stored as UTC
        if withdrawn is not None and withdrawn.tzinfo is None:
            withdrawn = withdrawn.replace(tzinfo=timezone.utc)
        return Stored(row.body, withdrawn)

    def withdraw(self, id: str, version: str, by: Publisher) -> None:
        """Withdraw an entry version: its namespace's owners only, as far as they may publish it (publish_problem:
        a tool needs tool-authors; a group member can't withdraw data stored under another user's users/<sub>/,
        whose bytes hydrowf-ogc then deletes). Any other kind than data is Invalid while an entry nobody withdrew
        still references it (_users): a pipeline goes before its tools and configs, a config before its schema.
        NotFound for an entry they can't see, NotAllowed for anyone else who can. Withdrawing it again changes
        nothing. An entry published while this commits may still name the version, and two owners withdrawing
        a datatype's last two versions at once may both pass; running a pipeline that names withdrawn data is
        refused (hydrowf-ogc)."""
        with self.engine.begin() as conn:
            row = conn.execute(select(entries.c.kind, entries.c.body, entries.c.owner.label("published_by"),
                                      entries.c.withdrawn_at)
                               .where(entries.c.id == id, entries.c.version == version,
                                      self._visible_to(by.sub))).first()
            if row is None:
                raise NotFound(f"no entry {id}@{version}")
            if self._namespace_problem(conn, namespace_of(id), by, record=False):
                raise NotAllowed(f"{namespace_of(id)}/ is someone else's; only its owners withdraw its versions")
            try:
                problem = publish_problem(ENTRY.validate_python(row.body), by)
            except ValidationError:                 # stored by an older core: its owner alone
                problem = None if row.published_by == by.sub else "this version was published by someone else"
            if problem:
                raise NotAllowed(f"you may not withdraw {id}@{version}: {problem}")
            if row.withdrawn_at is not None:
                return
            if row.kind != "data" and (users := self._users(conn, id, version, by.sub)):
                raise Invalid([f"{id}@{version} is still used by {', '.join(users)}: withdraw those first"])
            conn.execute(update(entries).where(entries.c.id == id, entries.c.version == version,
                                               entries.c.withdrawn_at.is_(None)).values(withdrawn_at=now()))

    def edit(self, id: str, changes: dict, was: dict, by: Publisher) -> list[dict]:
        """Set the labels `changes` (any of LABELS) on every version of `id` that `by` may see and nobody withdrew,
        given `was`, the same labels as `by` saw them; the versions as `visible` lists them afterwards. Invalid for
        labels core refuses or `was` without the same keys; NotFound when `by` sees no live version; NotAllowed
        for another's namespace, or a tool's labels without tool-authors (where data's bytes are doesn't matter:
        labels carry no read capability); Stale when `was` isn't the newest version's labels. One transaction,
        the rows locked in version order on Postgres: a second edit waits, then compares with what the first
        wrote, and a version published meanwhile keeps the labels it was published with. Only those keys of each
        body change; a version that changes gets an entry_edits row, so an edit that changes nothing writes
        nothing. shortcut: SQLite (pysqlite) begins the transaction only at the first write, so two edits at
        the same moment may both pass the `was` check; the later one writes the bodies it read, undoing the
        first (even a label it didn't set), and logs stale `old` labels. Fine for one developer; a cluster
        runs Postgres."""
        try:
            values = Labels.model_validate(changes).model_dump(mode="json", exclude_unset=True)
        except ValidationError as err:
            raise Invalid([f"set.{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in err.errors()]) from err
        if not values:
            raise Invalid([f"set: one or more of {', '.join(LABELS)}"])
        if not isinstance(was, dict) or set(was) != set(values):
            raise Invalid([f"was: the labels you saw, for the same keys as set ({', '.join(sorted(values))})"])
        with self.engine.begin() as conn:
            rows = sorted(conn.execute(select(entries.c.version, entries.c.kind, entries.c.body)
                                       .where(entries.c.id == id, self._listed(by.sub))
                                       .order_by(entries.c.version).with_for_update()),     # one lock order
                          key=lambda row: version_key(row.version))
            if not rows:
                raise NotFound(f"no entry {id}")
            if problem := self._namespace_problem(conn, namespace_of(id), by, record=False):
                raise NotAllowed(problem)
            if rows[0].kind == "tool" and TOOL_AUTHORS not in by.groups:     # an id's versions share its kind
                raise NotAllowed(f"editing a tool's labels needs the {TOOL_AUTHORS} group")
            if any(stored_label(rows[-1].body, name) != value for name, value in was.items()):    # the newest
                raise Stale(f"{id}'s labels changed since you read them; read them again")
            for row in rows:
                old = {name: stored_label(row.body, name) for name in values}
                if old == values:
                    continue
                conn.execute(update(entries).where(entries.c.id == id, entries.c.version == row.version)
                             .values(body={**row.body, **values}))
                conn.execute(insert(entry_edits).values(id=id, version=row.version, edited_by=by.sub,
                                                        old=old, new=values))
        return self.visible(by.sub, id=id)

    @staticmethod
    def _users(conn: Connection, id: str, version: str, sub: str) -> list[str]:
        """The entries nobody withdrew that reference id@version, named for `sub` when they are theirs or public,
        counted otherwise. A datatype is referenced by id: its version is used by an entry only while no other
        version nobody withdrew is one that entry may use (public, or for a private entry also its owner's, as
        _load finds them)."""
        live = entries.c.withdrawn_at.is_(None)
        others = conn.execute(select(entries.c.owner, entries.c.visibility).where(
            entries.c.id == id, entries.c.version != version, live)).all()
        public = Visibility.PUBLIC.value

        def left_for(row) -> bool:
            return any(o.visibility == public or (row.visibility != public and o.owner == row.owner) for o in others)

        named, hidden = [], 0
        # shortcut: reads every live entry per withdrawal; index references if the registry grows past thousands
        for row in conn.execute(select(entries.c.id, entries.c.version, entries.c.body, entries.c.owner,
                                       entries.c.visibility).where(live)):
            try:
                keys, datatype_ids = references(ENTRY.validate_python(row.body))
            except ValidationError:                 # stored by an older core: hydrowf-ogc can't run it either
                continue
            if (id, version) in keys or (id in datatype_ids and not left_for(row)):
                if row.owner == sub or row.visibility == public:
                    named.append(f"{row.id}@{row.version}")
                else:
                    hidden += 1
        return sorted(named) + ([f"{hidden} entries of others"] if hidden else [])

    def _referenced(self, conn: Connection, entry: Entry, sub: str) -> list[Entry]:
        """The entries `entry` references that it may use: public ones for a public entry, else also `sub`'s.
        A pipeline's also include the datatypes its tools carry (whether a link may be read in place depends
        on how the datatype stores it: check_pipeline's linked_read_problem) and its data sources' datatypes."""
        keys, datatype_ids = references(entry)
        caller = None if entry.visibility == Visibility.PUBLIC else sub
        found = self._load(conn, keys, datatype_ids, caller)
        if isinstance(entry, Pipeline):
            carried = {data for tool in found if isinstance(tool, Tool)
                       for param in tool.inputs + tool.outputs for data in param.choices}
            types = {data.type.key() for data in found if isinstance(data, DataSource)}
            found += self._load(conn, types - keys, carried - datatype_ids, caller)
        return found

    def _load(self, conn: Connection, keys: set[tuple[str, str]], datatype_ids: set[str],
              caller: str | None) -> list[Entry]:
        """The entries at `keys` and every version of the datatypes `datatype_ids` that `caller` may see and
        nobody withdrew."""
        if not keys and not datatype_ids:
            return []
        wanted = []
        if keys:
            wanted.append(tuple_(entries.c.id, entries.c.version).in_(list(keys)))
        if datatype_ids:
            wanted.append(entries.c.id.in_(list(datatype_ids)) & (entries.c.kind == "datatype"))
        query = select(entries.c.body).where(or_(*wanted), self._listed(caller))
        found = []
        for body in conn.scalars(query):
            try:
                found.append(ENTRY.validate_python(body))
            except ValidationError as err:             # stored by an older core: unusable, not fatal
                LOGGER.warning("entry %s@%s no longer validates: %s", body.get("id"), body.get("version"), err)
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

    def _claim(self, conn: Connection, entry: Entry, by: Publisher) -> None:
        """Check `by` may publish under `entry.id`'s namespace (recording it the first time), then that a new
        version keeps the id's kind (fixed by its first version)."""
        if problem := self._namespace_problem(conn, namespace_of(entry.id), by, record=True):
            raise NotAllowed(problem)      # first: a non-owner learns nothing more about the id
        row = conn.execute(select(entry_ids).where(entry_ids.c.id == entry.id)).mappings().first()
        if row is None:
            conn.execute(insert(entry_ids).values(id=entry.id, kind=entry.kind))
        elif row["kind"] != entry.kind:
            raise Invalid([f"{entry.id} is a {row['kind']} entry; a new version can't change its kind"])

    def add(self, entry: Entry, by: Publisher) -> Entry:
        """Publish `entry` as `by`'s. First a short read (whose namespace, whether the version exists, what the
        entry references), then the check, holding no connection (it may run someone's schema for seconds), then
        one transaction that claims the id and stores the version. A reference withdrawn in between is the race
        withdraw() already accepts. NotAllowed, Duplicate, Invalid, or Busy (isolate) when checks are queued."""
        entry = entry.model_copy(update={"owner": by.sub})
        key = f"{entry.id}@{entry.version}"
        same = (entries.c.id == entry.id, entries.c.version == entry.version)
        try:
            with self.engine.connect() as conn:
                if problem := self._namespace_problem(conn, namespace_of(entry.id), by, record=False):
                    raise NotAllowed(problem)     # first: a non-owner can't probe which versions exist
                if conn.scalar(select(entries.c.id).where(*same)):
                    raise Duplicate(f"{key} exists; publish a new version")
                kind = conn.scalar(select(entry_ids.c.kind).where(entry_ids.c.id == entry.id))
                if kind is not None and kind != entry.kind:      # early; _claim decides
                    raise Invalid([f"{entry.id} is a {kind} entry; a new version can't change its kind"])
                referenced = self._referenced(conn, entry, by.sub)
            if problem := platform_tool_problem(entry):
                raise Invalid([problem])
            if problems := self._problems(referenced, entry, key):
                raise Invalid(problems)
            with self.engine.begin() as conn:            # one transaction: the claim and the version together
                self._claim(conn, entry, by)
                if conn.scalar(select(entries.c.id).where(*same)):
                    raise Duplicate(f"{key} exists; publish a new version")
                conn.execute(insert(entries).values(
                    id=entry.id, version=entry.version, kind=entry.kind, owner=by.sub,
                    visibility=entry.visibility.value, body=entry.model_dump(mode="json")))
        except IntegrityError as err:      # a concurrent publish took this id or version first
            raise Duplicate(f"{key}, its id or its namespace was just taken; try again") from err
        except DataError as err:           # a value the database won't hold; its own words stay in the log
            LOGGER.warning("publishing %s: %s", key, err.orig)
            raise Invalid(["a value is too long for the registry's database"]) from err
        return entry

    @staticmethod
    def _problems(referenced: list[Entry], entry: Entry, key: str) -> list[str]:
        """The problems `entry` brings to `referenced`; in a separate process when that runs someone's schema
        (a config among them)."""
        if not any(isinstance(x, Config) for x in referenced + [entry]):
            before = set(check(referenced))
            return [p for p in check(referenced + [entry]) if p not in before]
        try:
            return new_problems(referenced, entry)
        except TooCostly as err:
            raise Invalid([f"checking {key} took {err}: its schema is too costly"]) from err
