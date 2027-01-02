"""Write docs/openapi.json, the OpenAPI file for the clients of the API.

It has the routes under /api whose answer has a model and the WebSocket events
that have one, and nothing else, so a change of another route or event does not
change the file. The tests check each answer and event that has a model
(tests/conftest.py), and that the file is up to date.

Run from the repository root:

    uv run python scripts/write_openapi.py
"""

from __future__ import annotations

import json
from pathlib import Path
from types import ModuleType

from fastapi.openapi.utils import get_openapi
from fastapi.routing import APIRoute, APIRouter
from pydantic import BaseModel, TypeAdapter

FILE = Path(__file__).resolve().parents[1] / "docs" / "openapi.json"


def answer_models(route: APIRoute) -> dict[int, type[BaseModel]]:
    """The model of each answer of the route that has one, by status code.

    A route names each code: ``4XX`` and ``default`` raise.
    """
    models = {int(status): answer.get("model") for status, answer in route.responses.items()}
    if route.response_model:
        models[route.status_code or 200] = route.response_model
    return {
        status: model for status, model in models.items()
        if isinstance(model, type) and issubclass(model, BaseModel)
    }


def render() -> str:
    from nerve.gateway import routes
    from nerve.gateway.live_events import LiveEvent

    # From the modules, not from register_all_routes(): the config and the
    # environment decide which of the routes that one registers.
    routers = [
        value for module in vars(routes).values() if isinstance(module, ModuleType)
        for value in vars(module).values() if isinstance(value, APIRouter)
    ]
    # OpenAPI requires a version. This one is not the version of Nerve.
    spec = get_openapi(title="Nerve", version="1", routes=[
        route for router in routers for route in router.routes
        if route.path.startswith("/api/") and answer_models(route)
    ])
    # FastAPI adds its own 422 to each route with parameters. Some routes have
    # another body for that status, and no test checks it.
    for path in spec["paths"].values():
        for operation in path.values():
            if "HTTPValidationError" in str(operation["responses"].get("422")):
                del operation["responses"]["422"]
    for name in ("HTTPValidationError", "ValidationError"):
        spec["components"]["schemas"].pop(name, None)
    # OpenAPI cannot describe a WebSocket, so its events are only schemas.
    events = TypeAdapter(LiveEvent).json_schema(ref_template="#/components/schemas/{model}")
    spec["components"]["schemas"].update(events.pop("$defs"), LiveEvent=events)
    return json.dumps(spec, indent=2, sort_keys=True) + "\n"


if __name__ == "__main__":
    FILE.write_text(render(), encoding="utf-8")
