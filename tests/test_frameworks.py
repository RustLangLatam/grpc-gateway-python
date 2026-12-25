"""The gateway mounted in each framework, under a prefix, next to the framework's own routes."""

from __future__ import annotations

import httpx
import pytest
from conftest import make_gateway
from litestar.types import Receive, Scope, Send


async def _get(app, path: str) -> httpx.Response:
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        return await c.get(path)


@pytest.fixture
def gw(upstream):
    return make_gateway(upstream[0])


async def test_fastapi_mount(gw):
    from fastapi import FastAPI

    app = FastAPI()

    @app.get("/health")
    def health():
        return {"ok": True}

    app.mount("/api", gw)
    assert (await _get(app, "/health")).json() == {"ok": True}
    r = await _get(app, "/api/v1/shelves/1/books/1")
    assert (r.status_code, r.json()["title"]) == (200, "Dune")
    assert (await _get(app, "/api/v1/echo/a%2Fb")).json()["id"] == "a/b"


async def test_starlette_mount(gw):
    from starlette.applications import Starlette
    from starlette.routing import Mount

    app = Starlette(routes=[Mount("/gw", app=gw)])
    r = await _get(app, "/gw/v1/shelves/1/books/2")
    assert r.json()["title"] == "Cosmos"


async def test_litestar_mount(gw):
    from litestar import Litestar, asgi

    @asgi("/api", is_mount=True, copy_scope=True)
    async def gateway(scope: Scope, receive: Receive, send: Send) -> None:
        await gw(scope, receive, send)

    app = Litestar(route_handlers=[gateway])
    r = await _get(app, "/api/v1/shelves/1/books/1")
    assert (r.status_code, r.json()["title"]) == (200, "Dune"), r.text


async def test_django_asgi_fallback(gw):
    import django
    from django.conf import settings

    if not settings.configured:
        settings.configure(ROOT_URLCONF=__name__, ALLOWED_HOSTS=["*"], DEBUG=True)
        django.setup()
    from django.core.asgi import get_asgi_application

    gw._fallback = get_asgi_application()  # unmatched requests go to Django
    assert (await _get(gw, "/v1/shelves/1/books/1")).json()["title"] == "Dune"
    r = await _get(gw, "/django/")
    assert (r.status_code, r.text) == (200, "from django")


def _django_view(request):
    from django.http import HttpResponse

    return HttpResponse("from django")


def _urlpatterns():
    from django.urls import path

    return [path("django/", _django_view)]


def __getattr__(name):  # Django imports ROOT_URLCONF lazily
    if name == "urlpatterns":
        return _urlpatterns()
    raise AttributeError(name)
