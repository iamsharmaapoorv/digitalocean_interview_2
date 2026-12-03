"""The request bodies that /docs fills in by default must be accepted as they stand."""

from typing import Any

import httpx
import pytest

from jobq.api.schemas import CREATE_SCHEDULE_EXAMPLE, SUBMIT_JOB_EXAMPLES


@pytest.mark.parametrize("name", list(SUBMIT_JOB_EXAMPLES))
async def test_every_submit_example_is_accepted(client: httpx.AsyncClient, name: str) -> None:
    response = await client.post("/v1/jobs", json=SUBMIT_JOB_EXAMPLES[name]["value"])

    assert response.status_code == 202, response.text


async def test_the_schedule_example_is_accepted(client: httpx.AsyncClient) -> None:
    response = await client.post("/v1/schedules", json=CREATE_SCHEDULE_EXAMPLE)

    assert response.status_code == 201, response.text


async def test_the_docs_offer_the_examples_as_defaults(client: httpx.AsyncClient) -> None:
    spec: dict[str, Any] = (await client.get("/openapi.json")).json()

    submit = spec["paths"]["/v1/jobs"]["post"]["requestBody"]["content"]["application/json"]
    assert list(submit["examples"]) == list(SUBMIT_JOB_EXAMPLES)
    assert next(iter(submit["examples"].values()))["value"]["type"] == "echo"
    schemas = spec["components"]["schemas"]
    assert schemas["CreateScheduleRequest"]["examples"] == [CREATE_SCHEDULE_EXAMPLE]
    assert (await client.get("/docs")).status_code == 200
