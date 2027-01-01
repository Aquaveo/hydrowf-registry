# hydrowf-registry

The hydrowf entry registry: tools, datatypes, data and pipelines, versioned and shared over HTTP. Built on
FastAPI; the entry models and their checks come from
[hydrowf-core](https://github.com/Aquaveo/hydrowf-core) (`hydrowf_core.models`, `hydrowf_core.registry`),
and so do bearer tokens (`hydrowf_core.auth`), shared with hydrowf-ogc.

```
client ──HTTPS + Bearer JWT──▶ uvicorn (FastAPI) ──▶ Store ──▶ SQLite (local) / Postgres (cluster)
                                  │                    └─ hydrowf_core: models validate, registry.check
                                  └─ publish_problem(): who may add which entry
```

## Routes

| Route | Who | What |
|---|---|---|
| `GET /entries?kind=tool\|datatype\|data\|pipeline` | anyone | The entries the caller may see: public ones and their own, not withdrawn |
| `GET /entries?namespace=<ns>` | anyone | The same, under one namespace |
| `GET /entries/{ns}/{name}` | anyone | That entry's versions, oldest first, not withdrawn |
| `GET /entries/{ns}/{name}/{version}` | anyone | One entry; a withdrawn one with a `Withdrawn-At` header |
| `POST /entries` | a bearer token | Publishes one entry version (201, `Location`) |
| `DELETE /entries/{ns}/{name}/{version}` | the namespace's owners (a tool: tool-authors too) | Withdraws a version (204) |
| `PATCH /entries/{ns}/{name}` | the namespace's owners (a tool: tool-authors too) | Edits title, description and tags of every version they see; the versions (200) |
| `GET /docs`, `GET /openapi.json` | anyone | The API, with the entry schemas |

- **Visibility.** A caller sees public entries and their own. Someone else's private entry is 404, the
  same as a missing one. `group` visibility counts as `owner` until groups can share.
- **Who may publish what** (`publish_problem`). A data source's `location` is a read capability (Argo stages
  hosted data with the cluster's credentials), so the rule for data follows where its bytes are:

  | Entry | Needs |
  |---|---|
  | tool | Keycloak group `tool-authors` |
  | datatype (a shape, no bytes) | any signed-in user |
  | data with a `url` (someone else's public data) | any signed-in user |
  | data with a `location` under `users/<sub>/` | that user only (`tool-authors` too) |
  | data with a `location` under `platform/`, or Iceberg `tables` | `tool-authors` |
  | pipeline | any signed-in user |

- **`produced_by`** (a job's output, kept: the job step that wrote it) comes only from hydrowf-ogc: next to
  the user's token, the request carries hydrowf-ogc's own in `X-Hydrowf-Service-Token`, with the realm role
  `produced-by-writer`. A user's token alone gets 403. Memoization will trust it.
- **Public data says when it is** (`catalog_problem`). Public data with a `location` or a `url` is a STAC Item
  in hydrowf-ogc's catalog, found by time, so it needs `extent.start_datetime` and `extent.end_datetime` (the
  period it covers; a static dataset gives its release as both): `422` otherwise. hydrowf-ogc fills `extent`
  from the data's manifest when it publishes an upload or a kept output. Private data and Iceberg tables
  aren't checked. Checked at publish only: seeding and stored versions are as they were.
- **Withdrawing.** The owners of a namespace may withdraw a version in it (`DELETE`). It leaves listings
  and what new entries may reference; reading it by id and version still answers, with `Withdrawn-At`, its
  body as published, so past runs still read what it was. A data version is withdrawn even while pipelines
  name it (running them is then refused); any other kind only once nothing that isn't withdrawn references
  it, so a pipeline goes before its tools and configs, a config before its schema (422 names what's left).
- **Editing labels** (hydrowf-core `docs/design/labels.md`). A version is immutable except its labels: title,
  description and tags, which nothing a run reads. `PATCH` with `{"set": {"title": "Basin"}, "was": {"title":
  "Basn"}}` sets them on every version of the entry the caller sees and nobody withdrew; `was` is what the
  caller saw, and `409` means the newest version's labels changed since. Core's limits apply (`422`). Each
  version that changed gets a row in `entry_edits` (who, when, before, after); nothing reads it over HTTP yet.

- **Ids are `<namespace>/<name>`, and the namespace is the owner** (hydrowf-core
  `docs/design/namespaces.md`):

  | Namespace | Who publishes under it |
  |---|---|
  | `hydrowf` | the `tool-authors` group (the platform; the seed's entries) |
  | a top-level Keycloak group, e.g. `usu-hydrology` | its members |
  | a username (the token's `preferred_username`, lower-cased) | that user |

  The first publish under a namespace records whose it is (the `namespaces` table), and it is never
  reassigned: a group can't take a user's name or the reverse, and a username given to someone else later
  doesn't bring the namespace (it is the first user's `sub`). A username that can't be a namespace (an
  e-mail address) gives none: that user publishes under their groups. A name that is both a user's username
  and one of their groups is the group's.
- **Reserve every publishing group's namespace** when seeding (`--group`, below), so no user whose username
  is the same name takes it first: usernames are chosen by users, groups by admins.
- **Reassigning a namespace** (admin only, if one was taken by mistake), in the registry's database:

  ```sql
  UPDATE namespaces SET kind = 'group', sub = NULL, group_name = 'usu-hydrology' WHERE name = 'usu-hydrology';
  ```

  The new owners publish new versions from then on. Versions already stored keep their publisher (`owner`)
  and visibility: a private version stays its publisher's alone until they withdraw it. Teams are Keycloak groups: add a
  person to the group and they publish under its namespace.
- **Public tools name their own namespace's datatypes or `hydrowf/`'s only**, so nobody else decides how a
  public tool's outputs are stored (render uses a datatype's newest version).
- **An id's kind is fixed** by its first version: a tool stays a tool, a datatype stays a datatype (422).
- **Versions are immutable.** Publishing an existing `id@version` is 409 for the namespace's owners; anyone
  else gets the 403 above first, so nobody can probe which versions of a private id exist. A change is a new
  version, of at most 32 characters. The labels are the exception: they are edited in place (`PATCH`, below).
- **Checks.** The models validate an entry (422), then `registry.check` runs it against the entries it
  references (a tool's datatypes, a data source's datatype, a pipeline's tools, data and the datatypes they
  carry), found among those its publisher can see, not withdrawn;
  for a **public** entry, among public entries only, so a public entry never depends on a private one. Only
  the problems the new entry brings are reported. Every 422 has FastAPI's shape (`loc`, `msg`, `type`).
- **Reads return what was stored**, without validating it again, so a stricter hydrowf-core later can't
  make old entries unreadable.
- **The owner** is the token's `sub`, whatever the body says.
- **Tokens.** Reads need none, but a bad token is 401 even on a read. 401s carry
  `WWW-Authenticate: Bearer` (`error="invalid_token"` when a token was sent).
- **Bodies** are at most 1 MiB, counted as they stream in (413), whatever `Content-Length` says.

## Run it locally

```bash
uv sync
uv run alembic upgrade head                                   # SQLite: ./registry.db
for group in evaluation fim nextgen; do                      # hydrowf-tools' dev seed, in this order
  uv run python -m hydrowf_registry.seed ../hydrowf-tools/$group/entries.yaml --group usu-hydrology
done
HYDROWF_OIDC_ISSUER=http://localhost:8080/realms/hydrowf HYDROWF_OIDC_AUDIENCE=hydrowf-api \
  uv run uvicorn --factory hydrowf_registry.app:app_from_env --port 8002
```

Or the image (each start runs the migrations; SQLite lives in the `/data` volume):

```bash
docker build -t hydrowf-registry .
docker run --rm -p 8002:8000 -v registry-data:/data --env-file registry.env hydrowf-registry
```

| Variable | What it sets |
|---|---|
| `DATABASE_URL` | The database. Default `sqlite:///registry.db` (`sqlite:////data/registry.db` in the image); a cluster: `postgresql+psycopg://user:password@host/db` |
| `HYDROWF_OIDC_ISSUER`, `HYDROWF_OIDC_AUDIENCE` | Bearer tokens, as for hydrowf-ogc. Without the issuer, reads work and every `POST` is 401 |
| `HYDROWF_OGC_CLIENT_ID` | hydrowf-ogc's Keycloak client: the `azp` its service token must have to set `produced_by`. Without it, no request may |
| `FORWARDED_ALLOW_IPS` | The ingress addresses whose `X-Forwarded-*` headers uvicorn trusts |

The seed is for a dev registry: in production, the registry is the source of truth and entries are published to it
(SDK, studio). The registry knows no model; the entries a dev registry starts with are in
[hydrowf-tools](https://github.com/Aquaveo/hydrowf-tools) (`<group>/entries.yaml`, seeded in the order its README
gives, since a group uses the ones before it). The seed brings the database to the latest schema first (Alembic), then
publishes an `entries.yaml` as the platform's: public, owner `hydrowf`, ids owned by the `tool-authors` group; datatypes first, then data,
tools and pipelines. Seeding again skips what is stored, whatever its labels: the stored ones stay, so a new title in the file under the
same version never lands (edit it with `PATCH`); a stored version whose content differs is an error.

## Keycloak

- Usernames that don't change ("Edit username" off), since a username is a namespace; the token carries it
  as `preferred_username` (the `profile` scope).
- The `tool-authors` group, and a **group membership mapper** on each calling client that writes the
  `groups` claim into access tokens, with **"Full group path" on**. With it off, Keycloak sends bare
  names, and a subgroup called `tool-authors` under any parent looks like the real group.
- The audience mapper for `hydrowf-api`, as for hydrowf-ogc.
- The realm role `produced-by-writer`, given to hydrowf-ogc's service account only (its client's "Service
  account roles"); realm roles reach the token as `realm_access.roles`. `HYDROWF_OGC_CLIENT_ID` names that
  client: a service token must also have it as `azp`. Without it, no request may set `produced_by`.

## Schema changes

Alembic, in `src/hydrowf_registry/migrations` (`alembic upgrade head` with `DATABASE_URL` set). Change
`db.py`, then add a revision with `uv run alembic revision --autogenerate -m "<what>"`;
`test_the_migration_matches_the_tables` fails until the two agree.

## Tests

```bash
uv run pytest
```

## Known gaps

- **No deprecating** an entry version (versions can be withdrawn), and a namespace is reassigned only by
  hand, in SQL (above).
- **Anyone can keep a public entry from being withdrawn** by referencing it from an entry of their own: its owner
  is told only how many entries of others still use it, with no way to reach them, and there is no override.
- **Some references don't hold an entry**: a pipeline's input datatype choices and step formats name datatypes
  that a withdrawal doesn't check (a tool naming the same datatype usually does). Withdrawing a datatype's newest
  version makes every tool that names it use the newest one left.
- **Withdrawing is racy at the edges**: an entry published while a withdrawal commits may still name it, and two
  owners withdrawing a datatype's last two versions at once may both pass.
- **Namespaces are first come, first served** for usernames: reserve every publishing group's namespace when
  seeding (`--group`), so a same-named user can't take it first.
- **No per-user quota** on how many entries one caller publishes.
- **External data URLs are checked by name only.** hydrowf-core refuses localhost, private, link-local
  and numeric hosts, but a public name can still resolve to an internal address: whatever fetches these
  URLs for users must check the address it connects to (SSRF).
- **Migrations run at every start** (Dockerfile). With several replicas on Postgres, run them once
  instead (an init Job) so two starts don't race.
- **Listings sort in Python** after one query; fine for thousands of entries.
- **Group visibility isn't read yet.** A caller sees public entries and their own; an entry shared with
  their group isn't listed to them.
