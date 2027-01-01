"""hydrowf-registry: entries over HTTP, on FastAPI.

    uvicorn --factory hydrowf_registry.app:app_from_env --host 0.0.0.0 --port 8000

    GET    /entries?kind=tool|datatype|data|schema|config|pipeline
                                            the entries the caller may see (public ones and their own), not
                                            withdrawn
    GET    /entries?namespace=<ns>          ... only those under one namespace
    GET    /entries/{ns}/{name}             that entry's versions the caller may see, oldest first, not withdrawn
    GET    /entries/{ns}/{name}/{version}   one entry; someone else's private entry is 404, like a missing one; a
                                            withdrawn one answers with a Withdrawn-At header, its body as stored
    POST   /entries                         publish one entry version (a bearer token; publish_problem and the
                                            namespace's owners decide, see hydrowf_registry.store)
    DELETE /entries/{ns}/{name}/{version}   withdraw a version (the namespace's owners, as far as they may publish
                                            it: a tool needs tool-authors, data where its bytes are; any kind but data
                                            once nothing current uses it)
    PATCH  /entries/{ns}/{name}             {"set": {labels}, "was": {the same labels, as seen}}: edit title,
                                            description and tags in place on every version the caller sees and
                                            nobody withdrew (the namespace's owners; a tool's: tool-authors); the
                                            versions, as GET lists them; 409 when `was` is out of date
    GET    /healthz                         200 once the app is up

Bearer tokens are Keycloak access tokens (hydrowf_core.auth: HYDROWF_OIDC_ISSUER, HYDROWF_OIDC_AUDIENCE),
the same as hydrowf-ogc's. Reads need none, but a bad token is a 401 even on a read: it never falls back
to anonymous. The entry's `owner` is always the token's `sub`. An entry id is <namespace>/<name>: the token's
`preferred_username` is the user's own namespace, their top-level groups are theirs too, and `hydrowf` is the
platform's (tool-authors).

A data source or config with `produced_by` (a job's output, kept or saved as a config) is published by
hydrowf-ogc for the user: next to the user's token it sends its own in X-Hydrowf-Service-Token, a token for
the same issuer and audience, issued to hydrowf-ogc's client (`azp`: HYDROWF_OGC_CLIENT_ID), whose realm
roles include `produced-by-writer` (its Keycloak service account's). Without HYDROWF_OGC_CLIENT_ID no request
may set it. `produced_by` names the job step that wrote the bytes (or the file a config was read from), and
memoization will trust a data source's, so a user's token alone can't set it.

A request body is at most MAX_BODY bytes, counted as it streams in (BodyLimit), whatever its headers say.
Every 422 has FastAPI's shape: {"detail": [{"loc": [...], "msg": "...", "type": "..."}]}.
"""
# No `from __future__ import annotations` here: FastAPI reads these annotations to wire dependencies,
# and string annotations could not name the dependencies local to create_app.
import os
from typing import Annotated, Literal

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Path, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from pydantic import BaseModel, ConfigDict
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from hydrowf_core.auth import BearerAuth, bearer_from_env, bearer_token, groups_from
from hydrowf_core.models import Entry
from hydrowf_core.models.entries import NAME, NAMESPACE, SemVer

from hydrowf_registry.db import engine_from_env
from hydrowf_registry.isolate import Busy
from hydrowf_registry.store import (Duplicate, Invalid, Labels, NotAllowed, NotFound, Publisher, Stale, Store,
                                    catalog_problem, publish_problem)

MAX_BODY = 1024 * 1024                    # bytes; an entry is a few KB
PRODUCED_BY_WRITER = "produced-by-writer"   # the realm role of hydrowf-ogc's service account
Namespace = Annotated[str, Path(pattern=rf"^{NAMESPACE}$")]
Name = Annotated[str, Path(pattern=rf"^{NAME}$")]
# Responses are the JSON stored at publish time, returned as is (never validated again on the way out,
# so a stricter hydrowf-core can't break reads); these only describe their shape in /docs.
ONE_ENTRY = {200: {"model": Entry, "description": "The entry, as published"}}
ENTRY_LIST = {200: {"model": list[Entry], "description": "Entries, as published"}}


class LabelEdit(BaseModel):
    """PATCH /entries/{ns}/{name}: the labels to set, checked with core's rules, and the same labels as the
    editor saw them, as stored (compared with the newest version's, never checked: an older core may have
    stored what today's refuses)."""
    model_config = ConfigDict(extra="forbid")
    set: Labels
    was: dict


def roles_from(claims: dict) -> frozenset[str]:
    """The Keycloak realm roles a verified token's claims name (realm_access.roles); empty otherwise."""
    access = claims.get("realm_access")
    roles = access.get("roles") if isinstance(access, dict) else None
    return frozenset(r for r in roles if isinstance(r, str)) if isinstance(roles, list) else frozenset()


def unauthorized(message: str, token_sent: bool) -> HTTPException:
    challenge = 'Bearer error="invalid_token"' if token_sent else "Bearer"
    return HTTPException(401, message, headers={"WWW-Authenticate": challenge})


def unprocessable(problems: list[str]) -> HTTPException:
    """The store's problems in FastAPI's own 422 shape, so clients read one shape."""
    return HTTPException(422, [{"loc": ["body"], "msg": problem, "type": "registry"} for problem in problems])


class BodyLimit:
    """ASGI middleware: reads every request's body before the app does, counting it, and answers 413 once
    it passes `max_body` (at once when Content-Length already says so). The app then gets the body replayed.
    Counting is what limits memory: a chunked body has no Content-Length, and a declared one can be wrong."""

    def __init__(self, app: ASGIApp, max_body: int = MAX_BODY):
        self.app, self.max_body = app, max_body

    async def too_large(self, scope: Scope, receive: Receive, send: Send) -> None:
        await JSONResponse({"detail": f"the body is over {self.max_body} bytes"}, status_code=413)(scope, receive, send)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        declared = dict(scope["headers"]).get(b"content-length", b"")
        if declared.isdigit() and int(declared) > self.max_body:
            return await self.too_large(scope, receive, send)
        chunks, size, more = [], 0, True
        while more:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            chunk = message.get("body", b"")
            size += len(chunk)
            if size > self.max_body:
                return await self.too_large(scope, receive, send)
            chunks.append(chunk)
            more = message.get("more_body", False)
        replayed = False

        async def replay() -> Message:
            nonlocal replayed
            if replayed:
                return await receive()        # after the body: disconnect, as the server reports it
            replayed = True
            return {"type": "http.request", "body": b"".join(chunks), "more_body": False}

        await self.app(scope, replay, send)


def create_app(store: Store, bearer: BearerAuth | None, service_client: str | None = None) -> FastAPI:
    """`service_client`: hydrowf-ogc's Keycloak client id, the only `azp` a service token may have; None:
    no request may set produced_by."""
    app = FastAPI(title="hydrowf-registry", version="0.1.0",
                  description="Versioned tools, datatypes, data, schemas, configs and pipelines")

    def caller(authorization: Annotated[str | None, Header()] = None) -> Publisher | None:
        """The token's caller, None without a bearer credential, 401 for any bearer credential not
        valid for us. A plain def: FastAPI runs it in a worker thread, where the key fetch may block."""
        token = bearer_token(authorization)
        if token is None:
            return None
        claims = bearer.claims(token) if bearer and token else None
        sub = claims.get("sub") if claims else None
        if not isinstance(sub, str) or not sub:
            raise unauthorized("Invalid bearer token", token_sent=True)
        username = claims.get("preferred_username")
        return Publisher(sub, groups_from(claims), username if isinstance(username, str) else None)

    def from_service(x_hydrowf_service_token: Annotated[str | None, Header()] = None) -> bool:
        """Whether the request carries hydrowf-ogc's own token (X-Hydrowf-Service-Token): valid for our
        issuer and audience, with the realm role produced-by-writer. A token that isn't valid is a 401."""
        if x_hydrowf_service_token is None:
            return False
        claims = bearer.claims(x_hydrowf_service_token) if bearer else None
        if claims is None:
            raise unauthorized("Invalid service token", token_sent=True)
        return (service_client is not None and claims.get("azp") == service_client
                and PRODUCED_BY_WRITER in roles_from(claims))

    def signed_in(who: Annotated[Publisher | None, Depends(caller)]) -> Publisher:
        if who is None:
            raise unauthorized("Authentication required", token_sent=False)
        return who

    def sub_of(who: Publisher | None) -> str | None:
        return who.sub if who else None

    @app.get("/healthz", include_in_schema=False)
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/entries", responses=ENTRY_LIST)
    def list_entries(who: Annotated[Publisher | None, Depends(caller)],
                     kind: Literal["tool", "datatype", "data", "schema", "config", "pipeline"] | None = None,
                     namespace: Annotated[str | None, Query(pattern=rf"^{NAMESPACE}$")] = None) -> list[dict]:
        return store.visible(sub_of(who), kind=kind, namespace=namespace)

    @app.get("/entries/{ns}/{name}", responses=ENTRY_LIST)
    def entry_versions(ns: Namespace, name: Name, who: Annotated[Publisher | None, Depends(caller)]) -> list[dict]:
        found = store.visible(sub_of(who), id=f"{ns}/{name}")
        if not found:
            raise HTTPException(404, f"no entry {ns}/{name}")
        return found

    @app.get("/entries/{ns}/{name}/{version}", responses=ONE_ENTRY)
    def get_entry(ns: Namespace, name: Name, version: SemVer, who: Annotated[Publisher | None, Depends(caller)],
                  response: Response) -> dict:
        id = f"{ns}/{name}"
        found = store.get(id, version, sub_of(who))
        if found is None:
            raise HTTPException(404, f"no entry {id}@{version}")
        if found.withdrawn_at is not None:      # a header: the body stays the entry as published
            response.headers["Withdrawn-At"] = found.withdrawn_at.isoformat()
        return found.body

    @app.delete("/entries/{ns}/{name}/{version}", status_code=204)
    def withdraw_entry(ns: Namespace, name: Name, version: SemVer,
                       who: Annotated[Publisher, Depends(signed_in)]) -> None:
        """Withdraw a version: left out of listings and new references, its body kept for past runs."""
        try:
            store.withdraw(f"{ns}/{name}", version, who)
        except NotFound as err:
            raise HTTPException(404, str(err)) from err
        except NotAllowed as err:
            raise HTTPException(403, str(err)) from err
        except Invalid as err:
            raise unprocessable(err.problems) from err

    @app.patch("/entries/{ns}/{name}", responses=ENTRY_LIST)
    def edit_labels(ns: Namespace, name: Name, edit: Annotated[LabelEdit, Body()],
                    who: Annotated[Publisher, Depends(signed_in)]) -> list[dict]:
        """Edit title, description and tags on every version the caller sees and nobody withdrew."""
        try:
            return store.edit(f"{ns}/{name}", edit.set.model_dump(mode="json", exclude_unset=True), edit.was, who)
        except NotFound as err:
            raise HTTPException(404, str(err)) from err
        except NotAllowed as err:
            raise HTTPException(403, str(err)) from err
        except Stale as err:
            raise HTTPException(409, str(err)) from err
        except Invalid as err:
            raise unprocessable(err.problems) from err

    @app.post("/entries", status_code=201, responses={201: {"model": Entry, "description": "The entry, as stored"}})
    async def add_entry(entry: Annotated[Entry, Body()], who: Annotated[Publisher, Depends(signed_in)],
                        service: Annotated[bool, Depends(from_service)], request: Request,
                        response: Response) -> dict:
        """Publish one entry version under a namespace that is yours: your username, a top-level group of
        yours, or hydrowf (the platform's, for tool-authors)."""
        if problem := publish_problem(entry, who):
            raise HTTPException(403, problem)
        if getattr(entry, "produced_by", None) is not None and not service:
            raise HTTPException(403, "produced_by is set by hydrowf-ogc when it publishes a job's output")
        if problem := catalog_problem(entry):
            raise unprocessable([problem])
        try:
            stored = await run_in_threadpool(store.add, entry, who)
        except Duplicate as err:
            raise HTTPException(409, str(err)) from err
        except NotAllowed as err:
            raise HTTPException(403, str(err)) from err
        except Invalid as err:
            raise unprocessable(err.problems) from err
        except Busy as err:                # configs' checks are queued (isolate.CONCURRENT)
            raise HTTPException(503, str(err), headers={"Retry-After": "10"}) from err
        ns, _, name = stored.id.partition("/")
        response.headers["Location"] = str(request.url_for("get_entry", ns=ns, name=name, version=stored.version))
        return stored.model_dump(mode="json")

    app.add_middleware(BodyLimit)
    return app


def app_from_env() -> FastAPI:
    """uvicorn's factory: DATABASE_URL (hydrowf_registry.db), the OIDC settings, and HYDROWF_OGC_CLIENT_ID."""
    return create_app(Store(engine_from_env()), bearer_from_env(), os.environ.get("HYDROWF_OGC_CLIENT_ID") or None)
