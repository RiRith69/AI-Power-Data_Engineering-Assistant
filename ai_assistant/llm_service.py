"""OpenAI-compatible Chat Completions endpoint. Credentials stay server-side."""

import os
from urllib.parse import urlparse

import httpx


async def complete(messages, tools, choice):
    base = os.environ["LLM_BASE_URL"].rstrip("/")
    url = urlparse(base)
    if url.scheme != "https" and not (
        url.scheme == "http" and url.hostname in ("localhost", "127.0.0.1", "host.docker.internal")
    ):
        raise ValueError("Use HTTPS for remote providers")
    async with httpx.AsyncClient(timeout=25, trust_env=False) as client:
        response = await client.post(
            base + "/chat/completions",
            headers={"Authorization": "Bearer " + os.environ["LLM_API_KEY"]},
            json={
                "model": os.environ["LLM_MODEL"],
                "messages": messages,
                "tools": tools,
                "tool_choice": choice,
            },
        )
        response.raise_for_status()
        return response.json()["choices"][0]["message"]
