"""hydrowf-registry: legos over HTTP, on FastAPI.

    uvicorn --factory hydrowf_registry.app:app_from_env --host 0.0.0.0 --port 8000

    GET    /legos?kind=tool|datatype|data|pipeline   the legos the caller may see (public ones and their
                                                     own), not withdrawn
    GET    /legos/{id}                    that lego's versions the caller may see, oldest first, not withdrawn
    GET    /legos/{id}/{version}          one lego; someone else's private lego is 404, like a missing one; a
                                          withdrawn one answers with a Withdrawn-At header, its body as stored
    POST   /legos[?owner_group=<group>]   publish one lego version (a bearer token; publish_problem and the
                                          id's owners decide, see hydrowf_registry.store)
    DELETE /legos/{id}/{version}          withdraw a data version (the id's owners)
    GET    /healthz                       200 once the app is up

Bearer tokens are Keycloak access tokens (hydrowf_core.auth: HYDROWF_OIDC_ISSUER, HYDROWF_OIDC_AUDIENCE),
the same as hydrowf-ogc's. Reads need none, but a bad token is a 401 even on a read: it never falls back
to anonymous. The lego's `owner` is always the token's `sub`.

A data lego with `produced_by` (a job's output, kept) is published by hydrowf-ogc for the user: next to the
user's token it sends its own in X-Hydrowf-Service-Token, a token for the same issuer and audience whose
realm roles include `produced-by-writer` (its Keycloak service account's). `produced_by` names the job
step that wrote the bytes, and memoization will trust it, so a user's token alone can't set it.

A request body is at most MAX_BODY bytes, counted as it streams in (BodyLimit), whatever its headers say.
Every 422 has FastAPI's shape: {"detail": [{"loc": [...], "msg": "...", "type": "..."}]}.
"""
# No `from __future__ import annotations` here: FastAPI reads these annotations to wire dependencies,
# and string annotations could not name the dependencies local to create_app.
from typing import Annotated, Literal

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from hydrowf_core.auth import BearerAuth, bearer_from_env, bearer_token, groups_from
from hydrowf_core.models import DataLego, Lego, ToolLego
from hydrowf_core.models.lego import LegoId, SemVer

from hydrowf_registry.db import engine_from_env
from hydrowf_registry.store import Duplicate, Invalid, NotAllowed, NotFound, Publisher, Store

MAX_BODY = 1024 * 1024                    # bytes; a lego is a few KB
TOOL_AUTHORS = "tool-authors"             # the Keycloak group that deploys tools and platform data
PRODUCED_BY_WRITER = "produced-by-writer"   # the realm role of hydrowf-ogc's service account
# A Keycloak group name, or a path of names as "Full group path" writes it without the leading "/"
GROUP = r"^[A-Za-z0-9][A-Za-z0-9 ._-]*(/[A-Za-z0-9][A-Za-z0-9 ._-]*)*$"
# Responses are the JSON stored at publish time, returned as is (never validated again on the way out,
# so a stricter hydrowf-core can't break reads); these only describe their shape in /docs.
ONE_LEGO = {200: {"model": Lego, "description": "The lego, as published"}}
LEGO_LIST = {200: {"model": list[Lego], "description": "Legos, as published"}}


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
    owner_part = lego.location.split("/")[1]
    if lego.location.startswith("users/"):
        return None if owner_part == caller.sub else "a location under users/<sub>/ is that user's alone"
    return None if author else f"publishing platform data needs the {TOOL_AUTHORS} group"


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


def create_app(store: Store, bearer: BearerAuth | None) -> FastAPI:
    app = FastAPI(title="hydrowf-registry", description="Versioned tool, data and pipeline legos",
                  version="0.1.0")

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
        return Publisher(sub, groups_from(claims))

    def from_service(x_hydrowf_service_token: Annotated[str | None, Header()] = None) -> bool:
        """Whether the request carries hydrowf-ogc's own token (X-Hydrowf-Service-Token): valid for our
        issuer and audience, with the realm role produced-by-writer. A token that isn't valid is a 401."""
        if x_hydrowf_service_token is None:
            return False
        claims = bearer.claims(x_hydrowf_service_token) if bearer else None
        if claims is None:
            raise unauthorized("Invalid service token", token_sent=True)
        return PRODUCED_BY_WRITER in roles_from(claims)

    def signed_in(who: Annotated[Publisher | None, Depends(caller)]) -> Publisher:
        if who is None:
            raise unauthorized("Authentication required", token_sent=False)
        return who

    def sub_of(who: Publisher | None) -> str | None:
        return who.sub if who else None

    @app.get("/healthz", include_in_schema=False)
    def healthz() -> dict:
        return {"status": "ok"}

    @app.get("/legos", responses=LEGO_LIST)
    def list_legos(who: Annotated[Publisher | None, Depends(caller)],
                   kind: Literal["tool", "datatype", "data", "pipeline"] | None = None) -> list[dict]:
        return store.visible(sub_of(who), kind=kind)

    @app.get("/legos/{id}", responses=LEGO_LIST)
    def lego_versions(id: LegoId, who: Annotated[Publisher | None, Depends(caller)]) -> list[dict]:
        found = store.visible(sub_of(who), id=id)
        if not found:
            raise HTTPException(404, f"no lego {id}")
        return found

    @app.get("/legos/{id}/{version}", responses=ONE_LEGO)
    def get_lego(id: LegoId, version: SemVer, who: Annotated[Publisher | None, Depends(caller)],
                 response: Response) -> dict:
        found = store.get(id, version, sub_of(who))
        if found is None:
            raise HTTPException(404, f"no lego {id}@{version}")
        lego, withdrawn_at = found
        if withdrawn_at is not None:      # a header: the body stays the lego as published
            response.headers["Withdrawn-At"] = withdrawn_at.isoformat()
        return lego

    @app.delete("/legos/{id}/{version}", status_code=204)
    def withdraw_lego(id: LegoId, version: SemVer, who: Annotated[Publisher, Depends(signed_in)]) -> None:
        """Withdraw a data version: left out of listings and new references, its body kept for past runs."""
        try:
            store.withdraw(id, version, who)
        except NotFound as err:
            raise HTTPException(404, str(err)) from err
        except NotAllowed as err:
            raise HTTPException(403, str(err)) from err
        except Invalid as err:
            raise unprocessable(err.problems) from err

    @app.post("/legos", status_code=201, responses={201: {"model": Lego, "description": "The lego, as stored"}})
    async def add_lego(lego: Annotated[Lego, Body()], who: Annotated[Publisher, Depends(signed_in)],
                       service: Annotated[bool, Depends(from_service)], request: Request, response: Response,
                       owner_group: Annotated[str | None, Query(max_length=255, pattern=GROUP)] = None) -> dict:
        """Publish one lego version. On an id's first version, `owner_group` (a Keycloak group you are
        in) makes the id the group's: its members publish the next versions."""
        if problem := publish_problem(lego, who):
            raise HTTPException(403, problem)
        if isinstance(lego, DataLego) and lego.produced_by is not None and not service:
            raise HTTPException(403, "produced_by is set by hydrowf-ogc when it publishes a job's output")
        try:
            stored = await run_in_threadpool(store.add, lego, who, owner_group)
        except Duplicate as err:
            raise HTTPException(409, str(err)) from err
        except NotAllowed as err:
            raise HTTPException(403, str(err)) from err
        except Invalid as err:
            raise unprocessable(err.problems) from err
        response.headers["Location"] = str(request.url_for("get_lego", id=stored.id, version=stored.version))
        return stored.model_dump(mode="json")

    app.add_middleware(BodyLimit)
    return app


def app_from_env() -> FastAPI:
    """uvicorn's factory: DATABASE_URL (hydrowf_registry.db) and the OIDC settings."""
    return create_app(Store(engine_from_env()), bearer_from_env())
