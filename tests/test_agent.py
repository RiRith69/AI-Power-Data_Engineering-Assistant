import asyncio
import json
import os

import httpx
import pytest

from ai_assistant.agent import ask
from ai_assistant.llm_service import complete


def configure(monkeypatch):
    monkeypatch.setenv("LLM_API_KEY", "test-token-only")
    monkeypatch.setenv("LLM_MODEL", "test-model")
    monkeypatch.setenv("LLM_BASE_URL", "https://example.invalid/v1")


def test_no_secret(monkeypatch):
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    assert "LLM_API_KEY" in asyncio.run(ask("Status?"))[0]


def test_http_contract(monkeypatch):
    configure(monkeypatch)

    async def post(client, url, headers, json):
        assert url == "https://example.invalid/v1/chat/completions"
        assert headers["Authorization"] == "Bearer test-token-only"
        assert json["tool_choice"] == "required"
        return httpx.Response(
            200,
            request=httpx.Request("POST", url),
            json={"choices": [{"message": {"content": "OK"}}]},
        )

    monkeypatch.setattr(httpx.AsyncClient, "post", post)
    assert asyncio.run(complete([], [], "required"))["content"] == "OK"


@pytest.mark.live
@pytest.mark.skipif(os.getenv("TEST_PROJECT") != "hrmtest", reason="requires test stack")
@pytest.mark.parametrize("mode", ["normal", "forbidden", "unverified", "timeout"])
def test_agent(monkeypatch, mode):
    configure(monkeypatch)

    async def model(messages, tools, choice):
        if mode == "timeout":
            raise httpx.ReadTimeout("test-token-only")
        if mode == "unverified":
            return {"content": "Fabricated success"}
        if choice == "required":
            name = "delete_data" if mode == "forbidden" else "get_table_record_count"
            return {
                "tool_calls": [
                    {
                        "id": "a",
                        "type": "function",
                        "function": {
                            "name": name,
                            "arguments": json.dumps({"table": "employees", "database": "source"}),
                        },
                    }
                ]
            }
        data = json.loads(messages[-1]["content"])
        return {"content": str(data["tables"][0]["rows"]) + " employees"}

    answer, evidence = asyncio.run(ask("How many employees?", model))
    assert "test-token-only" not in answer
    assert {
        "forbidden": "read-only",
        "unverified": "No verified",
        "timeout": "LLM unavailable",
        "normal": os.environ["EMPLOYEES"] + " employees",
    }[mode] in answer
    assert len(evidence) == int(mode == "normal")
