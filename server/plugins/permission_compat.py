"""Fit datasette-dashboards 0.8.0 to Datasette 1.0a41: its permission checks and its query URLs.

Datasette 1.0a20 replaced `datasette.permission_allowed(actor, action, resource, default)`
with `datasette.allowed(action=, resource=, actor=)`. datasette-dashboards 0.8.0 (its latest)
still calls the old one, for `view-instance` and for `execute-sql` on a database, so it fails
with an AttributeError. This maps those calls onto the new API, and does nothing on a
Datasette that still has the old one.

Datasette 1.0 also moved SQL queries from /db.json?sql= to /db/-/query.json?sql=, and redirects
the old URL. Each dashboard chart asks for the old one, so each waited an extra round trip.
`asgi_wrapper` serves the old URL as the new one instead, which checks permissions as ever.

Drop both once datasette-dashboards supports 1.0.
"""

import re
import urllib.parse
from collections.abc import Awaitable, Callable

from datasette import hookimpl
from datasette.app import Datasette
from datasette.database import Database
from datasette.resources import DatabaseResource


async def permission_allowed(
    self: Datasette,
    actor: dict | None,
    action: str,
    resource: Database | str | None = None,
    default: bool | None = None,
) -> bool:
    """Answer the old permission check with the new API.

    Parameters
    ----------
    self : Datasette
        The Datasette instance.
    actor : dict or None
        The actor asking.
    action : str
        The action, e.g. view-instance or execute-sql.
    resource : Database or str or None, optional
        The database the action is on, if any.
    default : bool or None, optional
        Ignored: the new API applies Datasette's own defaults.

    Returns
    -------
    bool
        Whether the actor may.
    """
    if isinstance(resource, Database):
        resource = resource.name
    if isinstance(resource, str):
        return await self.allowed(action=action, resource=DatabaseResource(database=resource), actor=actor)
    return await self.allowed(action=action, actor=actor)


if not hasattr(Datasette, "permission_allowed"):
    setattr(Datasette, "permission_allowed", permission_allowed)  # noqa: B010 - a new attribute


@hookimpl
def asgi_wrapper() -> Callable[[Callable[..., Awaitable[None]]], Callable[..., Awaitable[None]]]:
    """Serve /db.json?sql= as /db/-/query.json?sql=, without the redirect.

    Returns
    -------
    Callable
        The wrapper Datasette puts around its ASGI application.
    """

    def wrap(app: Callable[..., Awaitable[None]]) -> Callable[..., Awaitable[None]]:
        async def rewritten(scope: dict, receive: Callable, send: Callable) -> None:
            if scope["type"] == "http" and scope["method"] == "GET":
                old = re.fullmatch(r"/([^/.]+)\.json", scope["path"])
                if old and "sql" in urllib.parse.parse_qs(scope["query_string"].decode("latin-1")):
                    path = f"/{old[1]}/-/query.json"
                    scope = {**scope, "path": path, "raw_path": path.encode()}
            await app(scope, receive, send)

        return rewritten

    return wrap
