"""docs/openapi.json and the check that keeps its answer models true."""

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from pydantic import BaseModel

from scripts.write_openapi import FILE, render


def test_the_file_is_up_to_date():
    assert FILE.read_text(encoding="utf-8") == render(), (
        "docs/openapi.json does not have the current routes and models. Run: "
        "uv run python scripts/write_openapi.py"
    )


class Part(BaseModel):
    count: int


class Answer(BaseModel):
    detail: Part


@pytest.mark.parametrize("status", [200, 409, "409"])
@pytest.mark.parametrize(("part", "field"), [
    ({}, "detail.count"),
    ({"count": "1"}, "detail.count"),
    ({"count": None}, "detail.count"),
    ({"count": 1, "other": 1}, "detail.other"),
])
def test_an_answer_that_does_not_fit_its_model_fails(status, part, field):
    app = FastAPI()

    @app.get("/parts/{part_id}", responses={status: {"model": Answer}})
    async def get_part(part_id: str):
        if int(status) == 409:
            raise HTTPException(409, detail=part)
        return {"detail": part}

    with pytest.raises(AssertionError) as failure:
        TestClient(app).get("/parts/1")
    message = str(failure.value)
    assert f"GET /parts/{{part_id}} answered {status}" in message
    assert f"for Answer\n{field}\n" in message
