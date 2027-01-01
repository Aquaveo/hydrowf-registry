"""hydrowf-registry: the store, the HTTP rules, the seed and the migration, with stub keys.

The database is SQLite in a temporary directory, or the one TEST_DATABASE_URL names (CI's Postgres job;
its tables are dropped and migrated again for every test).
"""
import json
import os
import time
from pathlib import Path

import jwt
import pytest
import yaml
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient
from jwt.algorithms import RSAAlgorithm
from sqlalchemy import create_engine, insert, select, text

from hydrowf_core.auth import BearerAuth
from hydrowf_core.models import ENTRIES

from hydrowf_core.registry import check

from hydrowf_registry import app as registry_app, isolate
from hydrowf_registry.db import entry_edits, entry_ids, entries, metadata
from hydrowf_registry.seed import PLATFORM, migrate, seed
from hydrowf_registry.store import ENTRY, Publisher, Store, stored_label

ENTRIES_FILE = Path(__file__).parent / "fixtures" / "entries.yaml"      # hydrowf-ogc's registry/entries.yaml
SHIPPED = ENTRIES.validate_python(yaml.safe_load(ENTRIES_FILE.read_text()))

ISSUER = "https://keycloak.test/realms/hydrowf"
AUDIENCE = "hydrowf-api"
ALICE, BOB, CAROL = "a1cc0604-alice", "434e88e1-bob", "77aa0d1e-carol"
USERNAMES = {ALICE: "alice", BOB: "bob", CAROL: "carol"}       # preferred_username: each one's namespace
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
SIGNING_KEY = jwt.PyJWK({**RSAAlgorithm.to_jwk(KEY.public_key(), as_dict=True), "alg": "RS256", "kid": "test"})
OGC_CLIENT = "hydrowf-ogc"                     # hydrowf-ogc's Keycloak client: its service token's azp
AUTHOR = ["/tool-authors"]                     # Keycloak's groups claim, "Full group path" on
USU = ["/usu-hydrology"]


class StubKeys:
    def get_signing_key_from_jwt(self, token):
        return SIGNING_KEY


def bearer(sub=ALICE, groups=None, username=None):
    """A user's token; their username (namespace) is USERNAMES[sub] unless `username` says otherwise."""
    now = int(time.time())
    body = {"iss": ISSUER, "aud": AUDIENCE, "sub": sub, "iat": now, "exp": now + 300,
            "preferred_username": username or USERNAMES.get(sub, sub)}
    if groups is not None:
        body["groups"] = groups
    return {"Authorization": f"Bearer {jwt.encode(body, KEY, algorithm='RS256', headers={'kid': 'test'})}"}


@pytest.fixture
def engine(tmp_path):
    url = os.environ.get("TEST_DATABASE_URL") or f"sqlite:///{tmp_path / 'registry.db'}"
    engine = create_engine(url)
    with engine.begin() as conn:                  # a clean database (matters only on a shared Postgres)
        # children first; legos and lego_ids: a database from before 0004
        for table in ("entry_edits", "entries", "entry_ids", "legos", "lego_ids", "namespaces", "alembic_version"):
            conn.execute(text(f"DROP TABLE IF EXISTS {table}"))
    migrate(engine)
    yield engine
    engine.dispose()


@pytest.fixture
def store(engine):
    store = Store(engine)
    seed(store, SHIPPED)
    return store


@pytest.fixture
def client(store):
    return TestClient(registry_app.create_app(store, BearerAuth(ISSUER, AUDIENCE, keys=StubKeys()), OGC_CLIENT))


def shipped(id):
    return next(entry for entry in SHIPPED if entry.id == id).model_dump(mode="json")


def entry_like(id, new_id=None, version="9.9.9", **changes):
    """A shipped entry as a client would POST it: a new version, or under a new id (a new entry)."""
    return {**shipped(id), "id": new_id or id, "version": version, **changes}


EXTERNAL = "hydrowf/nwm-retrospective-3.0-forcing"     # data at a URL
MANAGED = "hydrowf/hydrofabric-v2.2"                   # data in Iceberg tables (tool-authors)
DATATYPE = "hydrowf/ngen-run"                          # a datatype (no bytes)
TOOL = "hydrowf/ngiab-run"
PIPELINE = "hydrowf/ngiab-simulation"


def post(client, entry, sub=ALICE, groups=None, username=None):
    return client.post("/entries", json=entry, headers=bearer(sub, groups, username))


def with_tool(pipeline, tool_id, version):
    """`pipeline` with its TOOL step pinned to another tool."""
    pipeline["steps"] = [{**s, "tool": {"id": tool_id, "version": version}} if s["tool"]["id"] == TOOL else s
                         for s in pipeline["steps"]]
    return pipeline


# ---- the seed and the schema


def test_the_seed_publishes_every_shipped_entry_as_the_platforms(store, engine):
    assert len(store.visible(None)) == len(SHIPPED)
    assert {body["owner"] for body in store.visible(None)} == {PLATFORM.sub}
    with engine.connect() as conn:
        rows = conn.execute(text("SELECT name, kind, group_name FROM namespaces")).all()
    assert [tuple(row) for row in rows] == [("hydrowf", "platform", "tool-authors")]


def test_seeding_again_skips_what_is_there(store, engine):
    migrate(engine)                                # the next start's `alembic upgrade head`: nothing to do
    added, skipped = seed(store, SHIPPED)
    assert added == [] and len(skipped) == len(SHIPPED)


def test_seeding_a_changed_entry_under_the_same_version_fails(store):
    changed = [entry.model_copy(update={"image": "ghcr.io/example/other:9.9.9"}) if entry.id == TOOL else entry
               for entry in SHIPPED]                # content: its labels may differ (edited in place)
    with pytest.raises(ValueError, match="bump its version"):
        seed(store, changed)


def test_the_migration_matches_the_tables(engine):
    with engine.connect() as conn:
        assert compare_metadata(MigrationContext.configure(conn), metadata) == []


# ---- reads: open, public entries plus the caller's own, as stored


def test_anyone_reads_the_public_entries(client):
    assert {x["id"] for x in client.get("/entries", params={"kind": "pipeline"}).json()} == {
        entry.id for entry in SHIPPED if entry.kind == "pipeline"}
    entry = shipped(TOOL)
    assert client.get(f"/entries/{TOOL}/{entry['version']}").json()["image"] == entry["image"]
    assert [x["version"] for x in client.get(f"/entries/{TOOL}").json()] == [entry["version"]]


def test_a_listing_can_be_one_namespaces(client):
    assert post(client, entry_like(EXTERNAL, "alice/forcing")).status_code == 201
    assert {x["id"] for x in client.get("/entries", params={"namespace": "alice"}, headers=bearer()).json()} == {
        "alice/forcing"}
    assert all(x["id"].startswith("hydrowf/") for x in client.get("/entries", params={"namespace": "hydrowf"}).json())
    assert client.get("/entries", params={"namespace": "Not_A_Namespace"}).status_code == 422


@pytest.mark.parametrize("path", ["/entries/nope/x", "/entries/nope/x/1.0.0"])
def test_a_missing_entry_is_404(client, path):
    assert client.get(path).status_code == 404


def test_a_bad_token_is_refused_even_on_reads(client):
    response = client.get("/entries", headers={"Authorization": "Bearer abc"})
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == 'Bearer error="invalid_token"'


def test_versions_sort_as_numbers(client):
    for version in ["1.9.0", "1.10.0", "1.2.0"]:
        assert post(client, entry_like(EXTERNAL, "alice/forcing", version)).status_code == 201
    versions = [x["version"] for x in client.get("/entries/alice/forcing", headers=bearer()).json()]
    assert versions == ["1.2.0", "1.9.0", "1.10.0"]


def test_a_stored_entry_an_older_core_wrote_still_reads(client, engine):
    """Reads return what was stored, so a stricter core can't break them; a check that needs such an entry
    treats it as missing (422), not as a server error."""
    old = {**shipped(TOOL), "id": "alice/old-tool", "version": "1.0.0", "visibility": "public", "removed_field": 1}
    with engine.begin() as conn:
        conn.execute(insert(entry_ids).values(id="alice/old-tool", kind="tool"))
        conn.execute(insert(entries).values(id="alice/old-tool", version="1.0.0", kind="tool", owner=ALICE,
                                            visibility="public", body=old))
    assert client.get("/entries").status_code == 200
    assert client.get("/entries/alice/old-tool/1.0.0").json()["removed_field"] == 1
    pipeline = with_tool(entry_like(PIPELINE, "alice/uses-old-tool"), "alice/old-tool", "1.0.0")
    assert post(client, pipeline).status_code == 422


# ---- publishing: which kinds a caller may publish (publish_problem)


@pytest.mark.parametrize("id, groups, status", [
    (TOOL, None, 403),
    (TOOL, AUTHOR, 201),
    (TOOL, ["tool-authors"], 201),             # "Full group path" off: the bare name
    (TOOL, ["/other/tool-authors"], 403),      # a subgroup of the same name is not the group
    (MANAGED, None, 403),
    (MANAGED, AUTHOR, 201),
    (EXTERNAL, None, 201),
    (PIPELINE, None, 201),
], ids=["tool", "tool-author", "tool-author-bare-name", "subgroup", "iceberg-data", "tool-author-iceberg",
        "external-data", "pipeline"])
def test_who_may_publish_which_kind(client, id, groups, status):
    response = post(client, entry_like(id, f"alice/new-{id.split('/')[1]}"[:103]), groups=groups)
    assert response.status_code == status, response.text


def test_publishing_needs_a_token(client):
    response = client.post("/entries", json=entry_like(EXTERNAL, "alice/anon-forcing"))
    assert response.status_code == 401 and response.headers["WWW-Authenticate"] == "Bearer"


def test_the_owner_is_the_token_not_the_body(client, store):
    response = post(client, entry_like(EXTERNAL, "alice/forcing", owner=BOB))
    assert response.status_code == 201 and response.json()["owner"] == ALICE
    assert response.headers["Location"].endswith("/entries/alice/forcing/9.9.9")
    assert store.get("alice/forcing", "9.9.9", ALICE)[0]["owner"] == ALICE


def test_a_memoizable_tool_is_stored_as_memoizable(client):
    # the registry validates with hydrowf-core's models, which forbid fields they don't know: an older core pin
    # refuses memoizable tools, and no run could ever reuse an output (hydrowf-core design user-data.md 8)
    tool = entry_like("hydrowf/cng-to-ngen", memoizable=True)
    response = post(client, tool, groups=AUTHOR)
    assert response.status_code == 201, response.text
    stored = client.get("/entries/hydrowf/cng-to-ngen/9.9.9", headers=bearer(ALICE, AUTHOR))
    assert stored.json()["memoizable"] is True


def test_a_version_is_immutable(client):
    entry = entry_like(EXTERNAL, "alice/forcing", visibility="public")
    assert post(client, entry).status_code == 201
    assert post(client, {**entry, "title": "changed"}).status_code == 409
    assert post(client, entry, BOB).status_code == 403          # not his namespace: told nothing about versions
    assert client.get("/entries/alice/forcing/9.9.9").json()["title"] == entry["title"]


def test_a_version_over_32_characters_is_422_and_reads_still_work(client):
    response = post(client, entry_like(EXTERNAL, "alice/forcing", version="1.0." + "1" * 5000))
    assert response.status_code == 422
    assert client.get("/entries").status_code == 200


# ---- namespaces: whose they are (design hydrowf-core namespaces.md)


@pytest.mark.parametrize("id, sub, groups, status", [
    ("alice/forcing", ALICE, None, 201),                   # her username
    ("bob/forcing", ALICE, None, 403),                     # someone else's username
    ("usu-hydrology/gages", ALICE, USU, 201),              # a group of hers
    ("usu-hydrology/gages", ALICE, None, 403),             # not a group of hers
    ("hydrowf/forcing", ALICE, None, 403),                 # the platform's
    ("hydrowf/forcing", ALICE, AUTHOR, 201),               # the platform's, by a tool-author
    ("other/forcing", ALICE, ["/other/sub"], 403),         # a subgroup gives no namespace
], ids=["own", "anothers", "group", "not-member", "platform", "platform-by-author", "subgroup"])
def test_who_may_publish_under_which_namespace(client, id, sub, groups, status):
    response = post(client, entry_like(EXTERNAL, id), sub, groups)
    assert response.status_code == status, response.text


def test_any_member_of_a_group_publishes_under_its_namespace(client):
    assert post(client, entry_like(EXTERNAL, "usu-hydrology/gages", "1.0.0"), ALICE, USU).status_code == 201
    assert post(client, entry_like(EXTERNAL, "usu-hydrology/gages", "1.1.0"), BOB, USU).status_code == 201
    assert post(client, entry_like(EXTERNAL, "usu-hydrology/gages", "1.2.0"), CAROL).status_code == 403
    assert post(client, entry_like(EXTERNAL, "usu-hydrology/gages", "1.3.0"), ALICE).status_code == 403   # left


def test_a_namespace_is_never_reassigned(client):
    assert post(client, entry_like(EXTERNAL, "alice/forcing")).status_code == 201       # alice/ is Alice's
    response = post(client, entry_like(EXTERNAL, "alice/other"), CAROL, username="alice")   # her old username
    assert response.status_code == 403 and "another user's namespace" in response.text
    response = post(client, entry_like(EXTERNAL, "alice/other"), BOB, ["/alice"])    # a group named alice
    assert response.status_code == 403
    assert post(client, entry_like(EXTERNAL, "usu-hydrology/x"), BOB, USU).status_code == 201
    response = post(client, entry_like(EXTERNAL, "usu-hydrology/y"), CAROL, username="usu-hydrology")
    assert response.status_code == 403                                            # a group's, not a user's


def test_a_username_that_cant_be_a_namespace_publishes_under_groups_only(client):
    response = post(client, entry_like(EXTERNAL, "carol/forcing"), CAROL, username="carol@example.org")
    assert response.status_code == 403 and "your username can't be a namespace" in response.text
    response = post(client, entry_like(EXTERNAL, "usu-hydrology/forcing"), CAROL, USU, username="carol@example.org")
    assert response.status_code == 201


def test_a_name_that_is_both_a_users_username_and_their_group_is_the_groups(client):
    answer = post(client, entry_like(EXTERNAL, "usu-hydrology/x"), CAROL, USU, username="usu-hydrology")
    assert answer.status_code == 201
    assert post(client, entry_like(EXTERNAL, "usu-hydrology/y"), BOB, USU).status_code == 201     # any member


def test_a_token_without_a_username_is_told_so(client):
    headers = bearer(ALICE)
    token = jwt.decode(headers["Authorization"][7:], options={"verify_signature": False})
    del token["preferred_username"]
    headers = {"Authorization": f"Bearer {jwt.encode(token, KEY, algorithm='RS256', headers={'kid': 'test'})}"}
    response = client.post("/entries", json=entry_like(EXTERNAL, "alice/forcing"), headers=headers)
    assert response.status_code == 403 and "no preferred_username" in response.text


def test_a_non_ascii_username_gives_no_namespace(client):
    response = post(client, entry_like(EXTERNAL, "kelvin/x"), CAROL, username="\u212aelvin")   # KELVIN SIGN
    assert response.status_code == 403


def test_the_namespaces_migration_refuses_a_database_with_entries(store, engine):
    from alembic import command
    from alembic.config import Config
    config = Config()
    config.set_main_option("script_location", "hydrowf_registry:migrations")
    with engine.begin() as conn:
        config.attributes["connection"] = conn
        command.downgrade(config, "0002")
    with pytest.raises(RuntimeError, match="can't be upgraded"), engine.begin() as conn:
        config.attributes["connection"] = conn
        command.upgrade(config, "head")


def test_a_username_is_a_namespace_in_lower_case(client):
    assert post(client, entry_like(EXTERNAL, "alice/forcing"), username="Alice").status_code == 201


def test_a_failed_first_version_claims_nothing(client):
    pipeline = entry_like(PIPELINE, "usu-hydrology/contested-sim")
    pipeline["steps"] = [{**step, "tool": {"id": "hydrowf/no-such-tool", "version": "1.0.0"}}
                         for step in pipeline["steps"]]
    assert post(client, pipeline, ALICE, USU).status_code == 422
    assert post(client, entry_like(PIPELINE, "usu-hydrology/contested-sim"), BOB, USU).status_code == 201


def test_an_ids_kind_is_fixed(client):
    assert post(client, entry_like(EXTERNAL, "alice/forcing", "1.0.0")).status_code == 201
    response = post(client, entry_like(PIPELINE, "alice/forcing", "2.0.0"))
    assert response.status_code == 422 and "can't change its kind" in response.json()["detail"][0]["msg"]


def test_a_datatype_stays_a_datatype(client):
    assert post(client, entry_like(DATATYPE, "alice/shape", "1.0.0")).status_code == 201
    response = post(client, entry_like(EXTERNAL, "alice/shape", "2.0.0"))
    assert response.status_code == 422 and "is a datatype" in response.json()["detail"][0]["msg"]


def test_a_non_owner_learns_nothing_about_a_namespaces_versions(client):
    assert post(client, entry_like(EXTERNAL, "alice/forcing", "1.0.0", visibility="owner")).status_code == 201
    assert post(client, entry_like(EXTERNAL, "alice/forcing", "1.0.0"), BOB).status_code == 403   # not 409


def test_reseeding_survives_a_core_default_the_stored_rows_lack(store, engine):
    """A row stored without a field the current core fills in with a default is still the same entry."""
    with engine.begin() as conn:
        body = conn.execute(text("SELECT body FROM entries WHERE id = :id"), {"id": EXTERNAL}).scalar_one()
        body = json.loads(body) if isinstance(body, str) else body
        body.pop("description", None)            # EntryBase.description defaults to ""
        conn.execute(entries.update().where(entries.c.id == EXTERNAL).values(body=body))
    added, skipped = seed(store, SHIPPED)
    assert added == [] and f"{EXTERNAL}@1.0.0" in skipped


def test_platform_ids_take_new_versions_from_tool_authors_only(client):
    assert post(client, entry_like(EXTERNAL, MANAGED, visibility="public"), BOB).status_code == 403
    assert post(client, entry_like(MANAGED), BOB, AUTHOR).status_code == 201


# ---- checks: against the entries referenced, which a public entry must find among public ones


def test_an_entry_that_does_not_fit_is_422_with_every_problem(client):
    pipeline = entry_like(PIPELINE, "alice/sim")
    pipeline["steps"] = [{**step, "tool": {"id": "hydrowf/no-such-tool", "version": "1.0.0"}}
                         for step in pipeline["steps"]]
    response = post(client, pipeline)
    assert response.status_code == 422
    problems = response.json()["detail"]
    assert len(problems) == len(pipeline["steps"])
    assert all({"loc", "msg", "type"} <= set(p) and "no-such-tool" in p["msg"] for p in problems)


def test_a_malformed_entry_is_422(client):
    response = post(client, entry_like(TOOL, "alice/tool", image="not pinned"), groups=AUTHOR)
    assert response.status_code == 422 and {"loc", "msg", "type"} <= set(response.json()["detail"][0])


@pytest.mark.parametrize("id", ["no-namespace", "users/x", "Alice/x", "alice/x-"])
def test_an_id_core_refuses_is_422(client, id):
    assert post(client, entry_like(EXTERNAL, id)).status_code == 422


def test_a_private_entry_is_its_owners_alone(client):
    assert post(client, entry_like(EXTERNAL, "alice/forcing", visibility="owner")).status_code == 201
    path = "/entries/alice/forcing/9.9.9"
    assert client.get(path, headers=bearer(ALICE)).status_code == 200
    assert client.get(path, headers=bearer(BOB)).status_code == 404
    assert client.get(path).status_code == 404
    assert "alice/forcing" not in {x["id"] for x in client.get("/entries", headers=bearer(BOB)).json()}


def test_a_pipeline_uses_only_tools_its_publisher_can_see(client):
    assert post(client, entry_like(TOOL, "alice/run", visibility="owner"), groups=AUTHOR).status_code == 201
    pipeline = with_tool(entry_like(PIPELINE, "bob/sim-on-alice-run", visibility="owner"), "alice/run", "9.9.9")
    assert post(client, pipeline, BOB).status_code == 422          # Bob can't see Alice's private tool
    mine = with_tool(entry_like(PIPELINE, "alice/sim-on-run", visibility="owner"), "alice/run", "9.9.9")
    assert post(client, mine, ALICE).status_code == 201           # Alice can, for her own private pipeline


def test_a_pipeline_cant_read_in_place_an_output_stored_as_one_tgz(client):
    reader = entry_like(TOOL, "alice/reader", visibility="owner")
    reader["inputs"] = [{**{k: v for k, v in param.items() if k != "path"}, "type": "dataset"}
                        if param["name"] == "ngen_run" else param for param in reader["inputs"]]
    assert post(client, reader, groups=AUTHOR).status_code == 201
    pipeline = entry_like("hydrowf/ngiab-rerun", "alice/reread", visibility="owner")
    pipeline["steps"] = [{**s, "tool": {"id": "alice/reader", "version": "9.9.9"}} if s["name"] == "run" else s
                         for s in pipeline["steps"]]
    response = post(client, pipeline)
    assert response.status_code == 422, response.text           # ngen-run keeps a run as one .tgz (archive: tgz)
    assert any(".tgz" in problem["msg"] for problem in response.json()["detail"])


def test_a_pipelines_labels_are_stored_and_read_back(client):
    pipeline = entry_like("hydrowf/ngiab-prepare", "alice/prepare")
    pipeline["labels"] = {"hydrowf/hydrofabric-v2.2@1.0.0": "CONUS hydrofabric"}
    assert post(client, pipeline).status_code == 201
    stored = client.get("/entries/alice/prepare/9.9.9", headers=bearer(ALICE)).json()
    assert stored["labels"] == {"hydrowf/hydrofabric-v2.2@1.0.0": "CONUS hydrofabric"}
    pipeline["labels"] = {"hydrowf/hydrofabric-v2.2@9.9.9": "not what it reads"}
    assert post(client, {**pipeline, "version": "9.9.10"}).status_code == 422


def test_a_public_entry_never_depends_on_a_private_one(client):
    assert post(client, entry_like(TOOL, "alice/run", visibility="owner"), groups=AUTHOR).status_code == 201
    pipeline = with_tool(entry_like(PIPELINE, "alice/public-sim", visibility="public"), "alice/run", "9.9.9")
    assert post(client, pipeline, ALICE).status_code == 422        # even its owner: others couldn't run it


def test_a_public_tool_names_datatypes_of_its_namespace_or_the_platforms_only(client):
    """Squatting (design namespaces.md 4): nobody else decides how a public tool's outputs are stored."""
    assert post(client, entry_like(DATATYPE, "bob/shape", visibility="public"), BOB).status_code == 201
    tool = entry_like(TOOL, "alice/run", visibility="public")
    tool["outputs"] = [{**param, "data": "bob/shape"} for param in tool["outputs"]]
    response = post(client, tool, groups=AUTHOR)
    assert response.status_code == 422 and "bob/shape" in response.text
    assert post(client, {**tool, "visibility": "owner"}, groups=AUTHOR).status_code == 201    # a private tool may
    assert post(client, entry_like(DATATYPE, "alice/shape", visibility="public")).status_code == 201
    tool["outputs"] = [{**param, "data": "alice/shape"} for param in tool["outputs"]]
    assert post(client, {**tool, "version": "9.9.10"}, groups=AUTHOR).status_code == 201       # its own namespace


# ---- request bodies: at most MAX_BODY bytes, counted


def test_a_body_over_max_body_is_413(client):
    huge = b"x" * (registry_app.MAX_BODY + 1)
    assert client.post("/entries", content=huge, headers=bearer()).status_code == 413
    chunks = (b"x" * 65536 for _ in range(registry_app.MAX_BODY // 65536 + 1))
    assert client.post("/entries", content=chunks, headers=bearer()).status_code == 413


def test_a_chunked_entry_is_read(client):
    body = json.dumps(entry_like(EXTERNAL, "alice/chunked-forcing")).encode()
    response = client.post("/entries", content=iter([body[:20], body[20:]]),
                           headers={**bearer(), "Content-Type": "application/json"})
    assert response.status_code == 201, response.text


# ---- pydantic at the door: path parameters are core's patterns; /docs shows the entry schema


@pytest.mark.parametrize("path", ["/entries/BAD_NS/x", "/entries/hydrowf/ngiab-run/not-a-version",
                                  "/entries/" + "a" * 40 + "/x", "/entries/hydrowf/x-"])
def test_a_malformed_namespace_name_or_version_is_422_before_the_database(client, path):
    assert client.get(path).status_code == 422


def test_the_docs_describe_the_entry_schema(client):
    get = client.get("/openapi.json").json()["paths"]["/entries/{ns}/{name}/{version}"]["get"]
    assert "discriminator" in json.dumps(get["responses"]["200"])


def test_external_data_must_point_at_a_public_host(client):
    metadata = entry_like(EXTERNAL, "alice/metadata-forcing")
    metadata["url"] = "https://169.254.169.254/latest/meta-data/"
    assert post(client, metadata).status_code == 422          # hydrowf-core's public_host, at the door


# ---- datatypes and data (design user-data.md 6.1): who may publish follows where the bytes are


def bearer_with_roles(roles, azp=OGC_CLIENT):
    """A token for hydrowf-ogc's service account (issued to `azp`), with these realm roles."""
    now = int(time.time())
    body = {"iss": ISSUER, "aud": AUDIENCE, "sub": "service-account-hydrowf-ogc", "iat": now, "exp": now + 300,
            "azp": azp, "realm_access": {"roles": roles}}
    return jwt.encode(body, KEY, algorithm="RS256", headers={"kid": "test"})


PERIOD = {"start_datetime": "2020-01-01T00:00:00Z", "end_datetime": "2020-12-31T00:00:00Z"}
ALICE_FILE = f"users/{ALICE}/data/alice/gpkg/1.0.0/s1/region.gpkg"


def hosted(id, location, version="1.0.0", type_id="hydrowf/hydrofabric-gpkg", **extra):
    return {"kind": "data", "id": id, "version": version, "title": id, "location": location,
            "type": {"id": type_id, "version": "1.0.0"}, "extent": PERIOD, **extra}


# ---- public data says when it is (the catalog finds it by time)


@pytest.mark.parametrize("entry, sub, groups, status", [
    (entry_like(EXTERNAL, "alice/forcing", extent=None), ALICE, None, 422),                 # public URL
    (entry_like(EXTERNAL, "alice/forcing", extent={"bbox": [-1, -1, 1, 1]}), ALICE, None, 422),   # place only
    (hosted("alice/gpkg", ALICE_FILE, visibility="public", extent=None), ALICE, None, 422),  # public bytes
    (hosted("alice/gpkg", ALICE_FILE, extent=None), ALICE, None, 201),                      # private: not listed
    (entry_like(EXTERNAL, "alice/forcing", extent=None, visibility="owner"), ALICE, None, 201),
    (entry_like(EXTERNAL, "alice/forcing", extent=None, visibility="group"), ALICE, None, 201),
    (entry_like(EXTERNAL, "alice/forcing", extent=PERIOD), ALICE, None, 201),               # a period: fine
    (entry_like(MANAGED, version="9.9.9"), ALICE, ["/tool-authors"], 201),                  # Iceberg: not an Item
], ids=["public-url", "public-url-place-only", "public-hosted", "private-hosted", "private-url", "group-url",
        "with-period", "iceberg"])
def test_public_data_needs_a_period(client, entry, sub, groups, status):
    response = post(client, {k: v for k, v in entry.items() if v is not None}, sub, groups)
    assert response.status_code == status, response.text
    if status == 422:                                       # the store's Invalid shape: one shape for clients
        [problem] = response.json()["detail"]
        assert problem["loc"] == ["body"] and problem["type"] == "registry"
        assert "extent.start_datetime" in problem["msg"]


def test_public_data_stored_without_a_period_can_still_be_withdrawn(client, store):
    old = hosted("alice/gpkg", ALICE_FILE, visibility="public", extent=None)
    entry = ENTRY.validate_python({k: v for k, v in old.items() if v is not None})
    store.add(entry, Publisher(ALICE, frozenset(), "alice"))      # stored before the rule: no POST check
    assert client.delete("/entries/alice/gpkg/1.0.0", headers=bearer(ALICE)).status_code == 204


@pytest.mark.parametrize("entry, sub, groups, status", [
    (hosted("alice/gpkg", ALICE_FILE), ALICE, None, 201),
    (hosted("bob/gpkg", f"users/{ALICE}/data/bob/gpkg/1.0.0/s1/region.gpkg"), BOB, None, 403),   # her prefix
    (hosted("bob/gpkg", f"users/{ALICE}/data/bob/gpkg/1.0.0/s1/region.gpkg"), BOB, AUTHOR, 403),  # authors too
    (hosted("hydrowf/gpkg-x", "platform/hydrowf/gpkg-x/1.0.0/s1/a.gpkg"), ALICE, None, 403),
    (hosted("hydrowf/gpkg-x", "platform/hydrowf/gpkg-x/1.0.0/s1/a.gpkg"), ALICE, AUTHOR, 201),
    (entry_like(DATATYPE, "alice/shape"), ALICE, None, 201),                   # a datatype: anyone
], ids=["own-prefix", "someone-elses-prefix", "tool-author-on-someone-elses", "platform", "platform-by-author",
        "datatype"])
def test_who_may_publish_data_follows_where_its_bytes_are(client, entry, sub, groups, status):
    response = post(client, entry, sub, groups)
    assert response.status_code == status, response.text


def test_listings_take_the_datatype_kind(client):
    ids = {x["id"] for x in client.get("/entries", params={"kind": "datatype"}).json()}
    assert {"hydrowf/ngen-run", "hydrowf/hydrofabric", "hydrowf/nwm-retrospective-forcing"} <= ids
    assert MANAGED not in ids


def test_a_data_source_needs_a_datatype_it_may_use(client):
    response = post(client, hosted("alice/gpkg", ALICE_FILE, type_id="hydrowf/no-such-type"))
    assert response.status_code == 422 and "is not a registered datatype" in response.text
    assert post(client, entry_like("hydrowf/hydrofabric-gpkg", "alice/shape", visibility="owner")).status_code == 201
    public = hosted("alice/gpkg", ALICE_FILE, type_id="alice/shape", visibility="public")
    public["type"]["version"] = "9.9.9"
    assert post(client, public).status_code == 422                 # a public copy of a private datatype
    assert post(client, {**public, "visibility": "owner"}).status_code == 201


KEPT = f"users/{ALICE}/runs/job-1/run/ngen-run/ngen-run.tgz"
PRODUCED = {"job": "job-1", "pipeline": {"id": PIPELINE, "version": "0.2.0"}, "step": "run", "output": "ngen_run"}


def kept(**extra):
    return hosted("alice/run", KEPT, type_id="hydrowf/ngen-run", produced_by=PRODUCED, **extra)


@pytest.mark.parametrize("service, azp, status", [
    (None, None, 403),                                       # the user's token alone
    (["produced-by-writer"], OGC_CLIENT, 201),
    (["offline_access"], OGC_CLIENT, 403),                   # a valid token without the role
    (["produced-by-writer"], "someone-else", 403),           # the role, given to another client by mistake
], ids=["user-only", "service", "service-without-role", "role-on-another-client"])
def test_produced_by_comes_only_from_hydrowf_ogc(client, service, azp, status):
    headers = bearer(ALICE)
    if service is not None:
        headers["X-Hydrowf-Service-Token"] = bearer_with_roles(service, azp)
    response = client.post("/entries", json=kept(), headers=headers)
    assert response.status_code == status, response.text


def test_a_kept_outputs_produced_by_keeps_the_configs_its_run_used(client):
    headers = {**bearer(ALICE), "X-Hydrowf-Service-Token": bearer_with_roles(["produced-by-writer"])}
    used = [{"id": "alice/my-lstm", "version": "0.1.0"}]
    entry = {**kept(), "produced_by": {**PRODUCED, "configs": used}}
    assert client.post("/entries", json=entry, headers=headers).status_code == 201
    stored = client.get("/entries/alice/run/1.0.0", headers=bearer(ALICE)).json()
    assert stored["produced_by"]["configs"] == used


def test_a_bad_service_token_is_401(client):
    headers = {**bearer(ALICE), "X-Hydrowf-Service-Token": "abc"}
    assert client.post("/entries", json=kept(), headers=headers).status_code == 401


def test_a_service_token_is_no_users_token(client):
    response = client.post("/entries", json=kept(),
                           headers={"X-Hydrowf-Service-Token": bearer_with_roles(["produced-by-writer"])})
    assert response.status_code == 401                       # whose data it is comes from the user's token


def test_the_service_cant_put_a_job_output_in_another_users_space(client):
    headers = {**bearer(BOB), "X-Hydrowf-Service-Token": bearer_with_roles(["produced-by-writer"])}
    entry = {**kept(), "id": "bob/run"}
    assert client.post("/entries", json=entry, headers=headers).status_code == 403    # Alice's runs/, Bob's token


def test_without_hydrowf_ogcs_client_id_nobody_sets_produced_by(store):
    client = TestClient(registry_app.create_app(store, BearerAuth(ISSUER, AUDIENCE, keys=StubKeys())))
    headers = {**bearer(ALICE), "X-Hydrowf-Service-Token": bearer_with_roles(["produced-by-writer"])}
    assert client.post("/entries", json=kept(), headers=headers).status_code == 403


def test_a_kept_output_without_produced_by_is_its_owners_like_any_hosted_data(client):
    entry = {k: v for k, v in kept().items() if k != "produced_by"}
    assert post(client, entry).status_code == 201


# ---- withdrawing a data version


def test_a_withdrawn_version_leaves_listings_and_new_references_but_still_reads(client):
    assert post(client, hosted("alice/gpkg", ALICE_FILE, visibility="public")).status_code == 201
    assert client.delete("/entries/alice/gpkg/1.0.0", headers=bearer(ALICE)).status_code == 204
    assert "alice/gpkg" not in {x["id"] for x in client.get("/entries").json()}
    assert client.get("/entries/alice/gpkg").status_code == 404
    read = client.get("/entries/alice/gpkg/1.0.0")
    assert read.status_code == 200 and read.headers["Withdrawn-At"] and read.json()["id"] == "alice/gpkg"
    reader = entry_like("hydrowf/ngiab-prepare", "alice/prepare")
    reader["steps"][0]["inputs"]["hydrofabric"] = {"data": {"id": "alice/gpkg", "version": "1.0.0"}}
    response = post(client, reader)
    assert response.status_code == 422 and "alice/gpkg@1.0.0 is not a registered data source" in response.text
    assert client.delete("/entries/alice/gpkg/1.0.0", headers=bearer(ALICE)).status_code == 204   # again: no change
    assert client.get("/entries/alice/gpkg/1.0.0").headers["Withdrawn-At"] == read.headers["Withdrawn-At"]
    assert read.headers["Withdrawn-At"].endswith("+00:00")              # UTC on SQLite and Postgres alike


def test_only_a_namespaces_owners_withdraw(client):
    assert post(client, hosted("alice/gpkg", ALICE_FILE, visibility="public")).status_code == 201
    assert client.delete("/entries/alice/gpkg/1.0.0", headers=bearer(BOB)).status_code == 403
    private = hosted("alice/private", f"users/{ALICE}/data/alice/private/1.0.0/s1/x")
    assert post(client, private).status_code == 201
    assert client.delete("/entries/alice/private/1.0.0", headers=bearer(BOB)).status_code == 404   # can't see it
    assert client.delete("/entries/alice/gpkg/1.0.0").status_code == 401
    tool = shipped(TOOL)
    response = client.delete(f"/entries/{TOOL}/{tool['version']}", headers=bearer(BOB, AUTHOR))
    assert response.status_code == 422 and "is still used by" in response.text and PIPELINE in response.text


def test_a_datatypes_last_version_is_kept_while_tools_name_it(client):
    response = client.delete("/entries/hydrowf/ngen-run/1.0.0", headers=bearer(BOB, AUTHOR))
    assert response.status_code == 422 and f"{TOOL}@" in response.json()["detail"][0]["msg"]


def test_a_group_member_cant_withdraw_what_another_member_stored(client):
    alices = hosted("usu-hydrology/gpkg", f"users/{ALICE}/data/usu-hydrology/gpkg/1.0.0/s1/region.gpkg",
                    visibility="public")
    assert post(client, alices, ALICE, USU).status_code == 201
    response = client.delete("/entries/usu-hydrology/gpkg/1.0.0", headers=bearer(BOB, USU))
    assert response.status_code == 403 and "users/<sub>/" in response.text          # its bytes are Alice's
    bobs = hosted("usu-hydrology/gpkg", f"users/{BOB}/data/usu-hydrology/gpkg/1.1.0/s1/region.gpkg", "1.1.0",
                  visibility="public")
    assert post(client, bobs, BOB, USU).status_code == 201
    assert client.delete("/entries/usu-hydrology/gpkg/1.1.0", headers=bearer(BOB, USU)).status_code == 204


# ---- labels: edited in place, on every version (hydrowf-core design labels.md)


def patch(client, id, set, was, sub=ALICE, groups=None):
    return client.patch(f"/entries/{id}", json={"set": set, "was": was}, headers=bearer(sub, groups))


def edits(engine):
    with engine.connect() as conn:
        return [tuple(row) for row in conn.execute(select(
            entry_edits.c.id, entry_edits.c.version, entry_edits.c.edited_by, entry_edits.c.old, entry_edits.c.new)
            .order_by(entry_edits.c.n))]


def test_an_edit_relabels_every_live_version_and_logs_each_one_it_changed(client, engine):
    for version in ("1.0.0", "1.1.0", "1.2.0"):
        entry = hosted("alice/gpkg", f"users/{ALICE}/data/alice/gpkg/{version}/s1/region.gpkg", version,
                       visibility="public", tags=["old"])
        assert post(client, entry).status_code == 201
    assert client.delete("/entries/alice/gpkg/1.0.0", headers=bearer(ALICE)).status_code == 204
    new = {"title": "Region", "tags": ["basin"]}
    response = patch(client, "alice/gpkg", new, {"title": "alice/gpkg", "tags": ["old"]})
    assert response.status_code == 200
    assert [(x["version"], x["title"], x["tags"]) for x in response.json()] == [
        ("1.1.0", "Region", ["basin"]), ("1.2.0", "Region", ["basin"])]
    withdrawn = client.get("/entries/alice/gpkg/1.0.0").json()
    assert (withdrawn["title"], withdrawn["tags"]) == ("alice/gpkg", ["old"])       # only past runs read it
    logged = [("alice/gpkg", v, ALICE, {"title": "alice/gpkg", "tags": ["old"]}, new) for v in ("1.1.0", "1.2.0")]
    assert edits(engine) == logged
    assert patch(client, "alice/gpkg", new, new).status_code == 200                   # changes nothing: no rows
    assert edits(engine) == logged
    assert post(client, hosted("alice/gpkg", f"users/{ALICE}/data/alice/gpkg/1.3.0/s1/region.gpkg", "1.3.0",
                               visibility="public", title="Basin", tags=["basin"])).status_code == 201
    assert patch(client, "alice/gpkg", {"title": "Basin"}, {"title": "Basin"}).status_code == 200
    assert [row[1] for row in edits(engine)[2:]] == ["1.1.0", "1.2.0"]              # 1.3.0 had it already


def test_seeding_again_keeps_labels_edited_in_place(store, client):
    tool = shipped(TOOL)
    assert patch(client, TOOL, {"title": "Run"}, {"title": tool["title"]}, BOB, AUTHOR).status_code == 200
    added, skipped = seed(store, SHIPPED)
    assert added == [] and f"{TOOL}@{tool['version']}" in skipped
    assert client.get(f"/entries/{TOOL}/{tool['version']}").json()["title"] == "Run"


def test_an_edit_changes_only_the_labels_even_in_a_body_an_older_core_stored(client, engine):
    body = {**hosted("alice/gpkg", ALICE_FILE, visibility="public"), "removed_field": 1}    # and no tags key
    with engine.begin() as conn:
        conn.execute(insert(entry_ids).values(id="alice/gpkg", kind="data"))
        conn.execute(insert(entries).values(id="alice/gpkg", version="1.0.0", kind="data", owner=ALICE,
                                            visibility="public", body=body))
    assert patch(client, "alice/gpkg", {"tags": ["basin"]}, {"tags": []}).status_code == 200
    assert client.get("/entries/alice/gpkg/1.0.0").json() == {**body, "tags": ["basin"]}
    assert stored_label({}, "title") is None and stored_label({}, "description") == ""     # no default: None


def test_a_stale_was_is_409_and_changes_nothing(client, engine):
    assert post(client, hosted("alice/gpkg", ALICE_FILE, visibility="public")).status_code == 201
    assert patch(client, "alice/gpkg", {"title": "Region"}, {"title": "alice/gpkg"}).status_code == 200
    response = patch(client, "alice/gpkg", {"title": "Basin"}, {"title": "alice/gpkg"})    # read before that edit
    assert response.status_code == 409 and "read them again" in response.text
    assert client.get("/entries/alice/gpkg/1.0.0").json()["title"] == "Region" and len(edits(engine)) == 1


def test_only_a_namespaces_owners_edit_and_a_tools_labels_need_tool_authors(client):
    assert post(client, hosted("alice/gpkg", ALICE_FILE, visibility="public")).status_code == 201
    assert post(client, hosted("alice/private", f"users/{ALICE}/data/alice/private/1.0.0/s1/x")).status_code == 201
    assert post(client, entry_like(TOOL, "alice/run", visibility="public"), groups=AUTHOR).status_code == 201
    seen = {"title": "alice/gpkg"}
    assert patch(client, "alice/gpkg", {"title": "Mine"}, seen, BOB).status_code == 403
    assert patch(client, "alice/private", {"title": "Mine"}, {"title": "alice/private"}, BOB).status_code == 404
    assert patch(client, "nobody/thing", {"title": "Mine"}, {"title": "thing"}).status_code == 404
    assert client.patch("/entries/alice/gpkg", json={"set": {"title": "Mine"}, "was": seen}).status_code == 401
    tool = {"title": shipped(TOOL)["title"]}
    response = patch(client, "alice/run", {"title": "Run"}, tool)
    assert response.status_code == 403 and "tool-authors" in response.text
    assert patch(client, "alice/run", {"title": "Run"}, tool, BOB, AUTHOR).status_code == 403   # not Bob's namespace
    assert patch(client, "alice/run", {"title": "Run"}, tool, groups=AUTHOR).status_code == 200
    assert patch(client, TOOL, {"title": "Run"}, tool, BOB, AUTHOR).status_code == 200       # the platform's
    assert client.delete("/entries/alice/gpkg/1.0.0", headers=bearer(ALICE)).status_code == 204
    assert patch(client, "alice/gpkg", {"title": "Mine"}, seen).status_code == 404          # every version withdrawn


def test_a_group_member_relabels_another_members_upload_but_not_their_private_version(client):
    public = hosted("usu-hydrology/gpkg", f"users/{ALICE}/data/usu-hydrology/gpkg/1.0.0/s1/region.gpkg",
                    visibility="public")
    private = hosted("usu-hydrology/gpkg", f"users/{ALICE}/data/usu-hydrology/gpkg/1.1.0/s1/region.gpkg", "1.1.0")
    assert post(client, public, ALICE, USU).status_code == 201 and post(client, private, ALICE, USU).status_code == 201
    response = patch(client, "usu-hydrology/gpkg", {"title": "Region"}, {"title": "usu-hydrology/gpkg"}, BOB, USU)
    assert response.status_code == 200 and [x["title"] for x in response.json()] == ["Region"]
    mine = client.get("/entries/usu-hydrology/gpkg", headers=bearer(ALICE, USU)).json()
    assert [x["title"] for x in mine] == ["Region", "usu-hydrology/gpkg"]          # Bob can't see 1.1.0


@pytest.mark.parametrize("set, was", [
    ({"owner": "me"}, {"owner": ""}),
    ({"title": "x" * 201}, {"title": "alice/gpkg"}),
    ({"tags": ["a", "a"]}, {"tags": []}),
    ({"title": "Region"}, {"title": "alice/gpkg", "tags": []}),
    ({}, {}),
], ids=["not-a-label", "title-201", "repeated-tag", "was-other-keys", "nothing"])
def test_an_edit_core_refuses_is_422_and_changes_nothing(client, engine, set, was):
    assert post(client, hosted("alice/gpkg", ALICE_FILE, visibility="public")).status_code == 201
    response = patch(client, "alice/gpkg", set, was)
    assert response.status_code == 422 and response.json()["detail"][0]["msg"]
    assert client.get("/entries/alice/gpkg/1.0.0").json()["title"] == "alice/gpkg" and edits(engine) == []


# ---- reserving groups' namespaces (seed --group)


def test_a_reserved_groups_namespace_is_its_members_not_a_same_named_user(client, store):
    assert store.reserve_group("ciroh") is True
    assert store.reserve_group("ciroh") is False                  # again: nothing changes
    response = post(client, entry_like(EXTERNAL, "ciroh/forcing"), CAROL, username="ciroh")
    assert response.status_code == 403                            # the username came second
    assert post(client, entry_like(EXTERNAL, "ciroh/forcing"), BOB, ["/ciroh"]).status_code == 201


@pytest.mark.parametrize("name", ["hydrowf", "users", "Not_Valid", "a/b"])
def test_only_a_group_name_can_be_reserved(store, name):
    with pytest.raises(ValueError, match="can't be a group's namespace"):
        store.reserve_group(name)


def test_a_namespace_already_someone_elses_isnt_reserved_over(client, store):
    assert post(client, entry_like(EXTERNAL, "alice/forcing")).status_code == 201
    with pytest.raises(ValueError, match="reassign it by hand"):
        store.reserve_group("alice")


def test_the_seed_reserves_the_groups_it_is_given(engine, monkeypatch, capsys):
    from hydrowf_registry import seed as seed_module
    monkeypatch.setattr(seed_module, "engine_from_env", lambda: engine)
    assert seed_module.main([str(ENTRIES_FILE), "--group", "ciroh", "--group", "usu-hydrology"]) == 0
    assert "groups reserved 2: ciroh usu-hydrology" in capsys.readouterr().out
    with engine.connect() as conn:
        rows = dict(conn.execute(text("SELECT name, kind FROM namespaces")).all())
    assert rows == {"hydrowf": "platform", "ciroh": "group", "usu-hydrology": "group"}


# ---- schemas and configs (design hydrowf-core configs.md 7)

EVAL = {"kind": "schema", "id": "alice/eval", "version": "1.0.0", "title": "evaluation",
        "json_schema": {"type": "object", "required": ["metrics"], "additionalProperties": False,
                        "properties": {"metrics": {"type": "array", "items": {"enum": ["kge", "nse"]}}}}}
EVAL_REF = {"id": "alice/eval", "version": "1.0.0"}
QUICK = {"kind": "config", "id": "alice/quick", "version": "0.1.0", "title": "quick", "type": EVAL_REF,
         "value": {"metrics": ["kge"]}}


def test_anyone_publishes_a_schema_and_a_config_and_reads_them_back(client):
    assert post(client, EVAL).status_code == 201
    assert post(client, QUICK).status_code == 201
    got = client.get("/entries/alice/quick/0.1.0", headers=bearer())
    assert got.status_code == 200 and got.json()["value"] == {"metrics": ["kge"]}
    assert [e["id"] for e in client.get("/entries?kind=schema", headers=bearer()).json()] == ["alice/eval"]
    assert [e["id"] for e in client.get("/entries?kind=config", headers=bearer()).json()] == ["alice/quick"]
    assert client.get("/entries/alice/quick/0.1.0").status_code == 404        # private: alice's alone


def test_a_config_that_breaks_its_schema_is_refused(client):
    post(client, EVAL)
    response = post(client, {**QUICK, "value": {"metrics": ["rmse"]}})
    assert response.status_code == 422
    assert "metrics/0: 'rmse' is not one of ['kge', 'nse']" in response.json()["detail"][0]["msg"]


def test_a_schema_whose_graph_hint_names_no_property_is_refused(client):
    """hydrowf-core graph-hint.md: the studio draws x-hydrowf-graph, so the registry checks it on publish."""
    hint = {"nodes": "/metrics", "edges": "/links"}
    response = post(client, {**EVAL, "json_schema": {**EVAL["json_schema"], "x-hydrowf-graph": hint}})
    assert response.status_code == 422
    assert "x-hydrowf-graph edges: /links is not an array or object property" in response.text


@pytest.mark.parametrize("service, status", [(None, 403), (["produced-by-writer"], 201)],
                         ids=["user-only", "service"])
def test_a_config_saved_from_a_job_output_comes_only_from_hydrowf_ogc(client, service, status):
    post(client, EVAL)
    headers = bearer(ALICE)
    if service is not None:
        headers["X-Hydrowf-Service-Token"] = bearer_with_roles(service)
    response = client.post("/entries", json={**QUICK, "produced_by": PRODUCED}, headers=headers)
    assert response.status_code == status, response.text
    if status == 201:
        stored = client.get("/entries/alice/quick/0.1.0", headers=bearer(ALICE)).json()
        assert {k: v for k, v in stored["produced_by"].items() if v is not None} == PRODUCED


def test_a_schema_in_someone_elses_namespace_is_403(client):
    assert post(client, {**EVAL, "id": "bob/eval"}).status_code == 403
    assert post(client, {**EVAL, "id": "hydrowf/eval"}).status_code == 403     # the platform's: tool-authors


def test_a_public_config_needs_a_public_schema(client):
    post(client, EVAL)                                                          # private
    response = post(client, {**QUICK, "visibility": "public"})
    assert response.status_code == 422 and "not a registered schema" in response.json()["detail"][0]["msg"]


def test_a_public_tool_names_only_its_own_or_the_platforms_schemas(client):
    post(client, {**EVAL, "visibility": "public"})
    tool = entry_like(TOOL, "hydrowf/evaluate", inputs=[{"name": "settings", "type": "config",
                                                         "schemas": [EVAL_REF]}], outputs=[], args=["{settings}"],
                      visibility="public")
    response = post(client, tool, groups=AUTHOR)
    assert response.status_code == 422 and "names schemas of its own namespace" in response.json()["detail"][0]["msg"]


def test_a_pipeline_loads_the_configs_it_names(client):
    post(client, EVAL)
    post(client, QUICK)
    tool = {"kind": "tool", "id": "alice/evaluate", "version": "0.1.0", "title": "evaluate", "image": "busybox:1.36",
            "args": ["{settings}"], "inputs": [{"name": "settings", "type": "config", "schemas": [EVAL_REF]}]}
    assert post(client, tool, groups=AUTHOR).status_code == 201
    pipeline = {"kind": "pipeline", "id": "alice/eval-run", "version": "0.1.0", "title": "run", "inputs": [],
                "steps": [{"name": "s", "tool": {"id": "alice/evaluate", "version": "0.1.0"},
                           "inputs": {"settings": {"config": {"id": "alice/quick", "version": "0.1.0"}}}}]}
    assert post(client, pipeline).status_code == 201
    missing = {**pipeline, "version": "0.2.0", "steps": [{**pipeline["steps"][0], "inputs": {
        "settings": {"config": {"id": "alice/quick", "version": "9.0.0"}}}}]}
    response = post(client, missing)
    assert response.status_code == 422 and "alice/quick@9.0.0" in response.json()["detail"][0]["msg"]


def test_an_entry_is_withdrawn_once_nothing_current_uses_it(client):
    post(client, EVAL)
    post(client, QUICK)
    tool = {"kind": "tool", "id": "alice/evaluate", "version": "0.1.0", "title": "evaluate", "image": "busybox:1.36",
            "args": ["{settings}"], "inputs": [{"name": "settings", "type": "config", "schemas": [EVAL_REF]}]}
    assert post(client, tool, groups=AUTHOR).status_code == 201
    pipeline = {"kind": "pipeline", "id": "alice/eval-run", "version": "0.1.0", "title": "run", "inputs": [],
                "steps": [{"name": "s", "tool": {"id": "alice/evaluate", "version": "0.1.0"},
                           "inputs": {"settings": {"config": {"id": "alice/quick", "version": "0.1.0"}}}}]}
    assert post(client, pipeline).status_code == 201

    def withdraw(path, groups=None):
        response = client.delete(f"/entries/{path}", headers=bearer(ALICE, groups))
        return response.status_code, response.json()["detail"][0]["msg"] if response.status_code == 422 else ""

    assert withdraw("alice/eval/1.0.0") == (422, "alice/eval@1.0.0 is still used by alice/evaluate@0.1.0, "
                                                 "alice/quick@0.1.0: withdraw those first")
    assert withdraw("alice/quick/0.1.0") == (422, "alice/quick@0.1.0 is still used by alice/eval-run@0.1.0: "
                                                  "withdraw those first")
    assert withdraw("alice/evaluate/0.1.0", AUTHOR)[0] == 422                    # the pipeline still names it
    assert [withdraw(p)[0] for p in ("alice/eval-run/0.1.0", "alice/quick/0.1.0")] == [204, 204]
    assert withdraw("alice/evaluate/0.1.0")[0] == 403                     # as for publishing: tool authors only
    assert [withdraw("alice/evaluate/0.1.0", AUTHOR)[0], withdraw("alice/eval/1.0.0")[0]] == [204, 204]
    assert not {"alice/eval", "alice/quick", "alice/evaluate", "alice/eval-run"} & {
        x["id"] for x in client.get("/entries", headers=bearer()).json()}
    assert client.get("/entries/alice/quick/0.1.0", headers=bearer()).headers["Withdrawn-At"]   # past runs read it


def test_a_datatype_version_goes_once_a_version_its_tools_may_use_is_left(client):
    def datatype(version, visibility):
        return post(client, entry_like(DATATYPE, "alice/x", version, visibility=visibility), groups=AUTHOR)

    assert [datatype("1.0.0", "public").status_code, datatype("1.1.0", "owner").status_code] == [201, 201]
    tool = {"kind": "tool", "id": "alice/t", "version": "0.1.0", "title": "t", "image": "busybox:1.36",
            "args": ["{folder}"], "inputs": [{"name": "folder", "type": "directory", "data": "alice/x"}],
            "visibility": "public"}
    assert post(client, tool, groups=AUTHOR).status_code == 201
    first = client.delete("/entries/alice/x/1.0.0", headers=bearer(ALICE, AUTHOR))
    assert first.status_code == 422 and "alice/t@0.1.0" in first.text   # 1.1.0 is alice's: no public tool may use it
    assert client.delete("/entries/alice/x/1.1.0", headers=bearer(ALICE, AUTHOR)).status_code == 204
    assert datatype("1.2.0", "public").status_code == 201
    assert client.delete("/entries/alice/x/1.0.0", headers=bearer(ALICE, AUTHOR)).status_code == 204


def test_withdrawing_again_changes_nothing_even_once_something_names_it(client, engine):
    post(client, EVAL)
    post(client, QUICK)
    tool = {"kind": "tool", "id": "alice/evaluate", "version": "0.1.0", "title": "evaluate", "image": "busybox:1.36",
            "args": ["{settings}"], "inputs": [{"name": "settings", "type": "config", "schemas": [EVAL_REF]}]}
    assert post(client, tool, groups=AUTHOR).status_code == 201
    pipeline = {"kind": "pipeline", "id": "alice/eval-run", "version": "0.1.0", "title": "run", "inputs": [],
                "steps": [{"name": "s", "tool": {"id": "alice/evaluate", "version": "0.1.0"},
                           "inputs": {"settings": {"config": {"id": "alice/quick", "version": "0.1.0"}}}}]}
    assert post(client, pipeline).status_code == 201
    with engine.begin() as conn:            # as the publish race leaves it: withdrawn while a pipeline names it
        conn.execute(text("UPDATE entries SET withdrawn_at = CURRENT_TIMESTAMP WHERE id = 'alice/quick'"))
    assert client.delete("/entries/alice/quick/0.1.0", headers=bearer()).status_code == 204


def test_another_users_private_entry_blocks_a_withdrawal_without_being_named(client):
    post(client, {**EVAL, "visibility": "public"})
    bobs = {**QUICK, "id": "bob/quick"}
    assert post(client, bobs, BOB).status_code == 201
    response = client.delete("/entries/alice/eval/1.0.0", headers=bearer())
    message = response.json()["detail"][0]["msg"]
    assert response.status_code == 422 and "1 entries of others" in message and "bob/" not in message


def test_checking_a_config_past_its_time_is_refused(client, monkeypatch):
    post(client, EVAL)
    monkeypatch.setattr(isolate, "SECONDS", 0.0001)
    response = post(client, QUICK)
    assert response.status_code == 422
    assert response.json()["detail"][0]["msg"] == ("checking alice/quick@0.1.0 took more than 0.0001 seconds: its "
                                                   "schema is too costly")
    monkeypatch.undo()
    assert post(client, QUICK).status_code == 201                               # nothing was stored before


def test_a_check_past_its_memory_is_too_costly():
    schema = ENTRY.validate_python(EVAL)
    config = ENTRY.validate_python({**QUICK, "value": {"metrics": ["kge"] * 20_000}})
    with pytest.raises(isolate.TooCostly, match="MiB"):              # below what the child holds: no new memory
        isolate.new_problems([schema], config, memory=64 * 1024 * 1024)


def test_checks_wait_for_a_free_slot(client, monkeypatch):
    post(client, EVAL)
    for _ in range(isolate.CONCURRENT):
        isolate._slots.acquire()
    try:
        monkeypatch.setattr(isolate, "WAIT", 0.05)
        response = post(client, QUICK)
    finally:
        for _ in range(isolate.CONCURRENT):
            isolate._slots.release()
    assert response.status_code == 503 and response.headers["Retry-After"] == "10"


def test_the_seed_puts_schemas_and_configs_before_the_tools_that_name_them(store):
    tool = {"kind": "tool", "id": "hydrowf/evaluate", "version": "0.1.0", "title": "evaluate", "image": "busybox:1.36",
            "args": ["{settings}"], "inputs": [{"name": "settings", "type": "config",
                                                "schemas": [{"id": "hydrowf/eval", "version": "1.0.0"}]}]}
    schema = {**EVAL, "id": "hydrowf/eval"}
    config = {**QUICK, "id": "hydrowf/quick", "type": {"id": "hydrowf/eval", "version": "1.0.0"}}
    added, _ = seed(store, ENTRIES.validate_python([tool, config, schema]))
    assert added == ["hydrowf/eval@1.0.0", "hydrowf/quick@0.1.0", "hydrowf/evaluate@0.1.0"]


def test_the_isolated_check_finds_what_check_finds():
    schema, config = ENTRY.validate_python(EVAL), ENTRY.validate_python({**QUICK, "value": {"metrics": [1]}})
    assert isolate.new_problems([schema], config) == check([schema, config])


DATATYPE_ON_EVAL = {"kind": "datatype", "id": "alice/eval-file", "version": "1.0.0", "title": "evaluation file",
                    "storage": {"driver": "stac", "format": "other"}, "config_schema": EVAL_REF}


def test_a_datatype_names_a_schema_it_may_use(client):
    unknown = post(client, DATATYPE_ON_EVAL)
    assert unknown.status_code == 422 and "is not a registered schema" in unknown.json()["detail"][0]["msg"]
    post(client, EVAL)
    assert post(client, DATATYPE_ON_EVAL).status_code == 201


def test_the_seed_puts_a_schema_before_the_datatype_that_names_it(store):
    schema = {**EVAL, "id": "hydrowf/eval"}
    on_eval = {"id": "hydrowf/eval", "version": "1.0.0"}
    datatype = {**DATATYPE_ON_EVAL, "id": "hydrowf/eval-file", "config_schema": on_eval}
    added, _ = seed(store, ENTRIES.validate_python([datatype, schema]))
    assert added == ["hydrowf/eval@1.0.0", "hydrowf/eval-file@1.0.0"]
