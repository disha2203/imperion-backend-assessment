import asyncio
import json
import logging
import random
from dataclasses import dataclass
from typing import Any

import httpx
from pydantic import ValidationError

from app.config import settings
from app.schemas import QualificationOutput

logger = logging.getLogger(__name__)

RETRYABLE_HTTP_STATUSES = frozenset({429, 502, 503, 504})


class TransientLLMError(Exception):
    """Raised on retryable upstream failures (429, 5xx, timeouts, network errors)."""


class MalformedLLMOutputError(Exception):
    """Raised when LLM returns invalid JSON or fails QualificationOutput validation."""

    def __init__(self, message: str, raw_response: str | None = None, attempts: int = 1):
        super().__init__(message)
        self.raw_response = raw_response
        self.attempts = attempts


@dataclass(slots=True)
class LLMQualificationResult:
    output: QualificationOutput
    model_used: str
    attempts: int
    raw_response: str


def compute_backoff_delay(
    attempt: int,
    base_seconds: float,
    max_seconds: float,
    jitter_seconds: float,
) -> float:
    exponential = min(max_seconds, base_seconds * (2 ** max(0, attempt - 1)))
    jitter = random.uniform(0.0, max(0.0, jitter_seconds))
    return round(exponential + jitter, 3)


def _parse_and_validate(raw_text: str) -> QualificationOutput:
    try:
        parsed = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        raise MalformedLLMOutputError(
            f"Invalid JSON from LLM: {exc}", raw_response=raw_text
        ) from exc

    if not isinstance(parsed, dict):
        raise MalformedLLMOutputError(
            f"Expected JSON object from LLM, got {type(parsed).__name__}",
            raw_response=raw_text,
        )

    try:
        return QualificationOutput.model_validate(parsed)
    except ValidationError as exc:
        raise MalformedLLMOutputError(
            f"Schema validation failed: {exc}", raw_response=raw_text
        ) from exc


async def _call_openai(
    client: httpx.AsyncClient,
    lead_data: dict[str, Any],
    correction_feedback: str | None,
    correlation_id: str | None,
) -> tuple[str, str]:
    system_prompt = (
        "You are a B2B lead qualification engine. Return ONLY a strict JSON object with keys: "
        "score (integer 0-100), tier ('HOT' | 'WARM' | 'COLD'), "
        "intent_category (string), reasoning (string, max 250 characters)."
    )
    user_content = json.dumps(
        {
            "name": lead_data["name"],
            "company": lead_data["company"],
            "email": lead_data["email"],
            "message": lead_data["message"],
            "source_metadata": lead_data.get("source_metadata", {}),
        }
    )
    messages = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_content},
    ]
    if correction_feedback:
        messages.append(
            {
                "role": "user",
                "content": (
                    f"Your previous output failed validation: {correction_feedback}. "
                    "Return ONLY a corrected valid JSON object matching the schema."
                ),
            }
        )

    headers = {
        "Authorization": f"Bearer {settings.OPENAI_API_KEY}",
        "Content-Type": "application/json",
    }
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id

    url = f"{settings.OPENAI_API_BASE_URL.rstrip('/')}/chat/completions"
    response = await client.post(
        url,
        headers=headers,
        json={
            "model": settings.OPENAI_MODEL,
            "temperature": 0,
            "response_format": {"type": "json_object"},
            "messages": messages,
        },
        timeout=settings.LLM_TIMEOUT_SECONDS,
    )

    if response.status_code in RETRYABLE_HTTP_STATUSES:
        raise TransientLLMError(f"OpenAI transient HTTP {response.status_code}")
    if response.status_code >= 400:
        raise MalformedLLMOutputError(
            f"OpenAI non-retryable HTTP {response.status_code}: {response.text[:300]}",
            raw_response=response.text[:1000],
        )

    body = response.json()
    try:
        raw_text = body["choices"][0]["message"]["content"]
    except (KeyError, IndexError, TypeError) as exc:
        raise MalformedLLMOutputError(
            f"Unexpected OpenAI response envelope: {exc}",
            raw_response=response.text[:1000],
        ) from exc

    return raw_text, settings.OPENAI_MODEL


async def _call_mock_llm(
    client: httpx.AsyncClient,
    lead_data: dict[str, Any],
    correlation_id: str | None,
) -> tuple[str, str]:
    headers = {"Content-Type": "application/json"}
    if correlation_id:
        headers["X-Correlation-ID"] = correlation_id

    payload = {
        "lead_id": str(lead_data["lead_id"]),
        "name": str(lead_data.get("name", "")),
        "company": str(lead_data.get("company", "")),
        "email": str(lead_data.get("email", "")),
        "message": str(lead_data.get("message", "")),
    }

    response = await client.post(
        settings.MOCK_LLM_URL,
        headers=headers,
        json=payload,
        timeout=settings.LLM_TIMEOUT_SECONDS,
    )

    if response.status_code in RETRYABLE_HTTP_STATUSES:
        raise TransientLLMError(f"Mock LLM transient HTTP {response.status_code}")
    if response.status_code >= 400:
        raise MalformedLLMOutputError(
            f"Mock LLM non-retryable HTTP {response.status_code}: {response.text[:300]}",
            raw_response=response.text[:1000],
        )

    return response.text, "mock-llm"


async def qualify_lead_with_llm(
    lead_data: dict[str, Any],
    *,
    correlation_id: str | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> LLMQualificationResult:
    """Qualify a lead using OpenAI (when OPENAI_API_KEY is set) or the local mock LLM.

    - Retries transient upstream failures (429/502/503/504/timeouts) with exponential backoff + jitter.
    - Retries malformed JSON or Pydantic schema errors with bounded self-correction (max 2 retries).
    """
    use_openai = bool(settings.OPENAI_API_KEY and settings.OPENAI_API_KEY.strip())
    max_correction_attempts = 1 + max(0, settings.LLM_MAX_CORRECTION_RETRIES)
    max_transient_retries = max(0, settings.LLM_MAX_TRANSIENT_RETRIES)

    correction_feedback: str | None = None
    last_raw: str | None = None
    total_attempts = 0
    transient_failures = 0

    async def _run(client: httpx.AsyncClient) -> LLMQualificationResult:
        nonlocal correction_feedback, last_raw, total_attempts, transient_failures

        correction_attempt = 0
        while correction_attempt < max_correction_attempts:
            total_attempts += 1
            try:
                if use_openai:
                    raw_text, model_used = await _call_openai(
                        client, lead_data, correction_feedback, correlation_id
                    )
                else:
                    raw_text, model_used = await _call_mock_llm(
                        client, lead_data, correlation_id
                    )
            except (httpx.TimeoutException, httpx.RequestError, TransientLLMError) as exc:
                transient_failures += 1
                if transient_failures > max_transient_retries:
                    raise TransientLLMError(
                        f"Exhausted {max_transient_retries} transient LLM retries: {exc}"
                    ) from exc

                delay = compute_backoff_delay(
                    transient_failures,
                    settings.LLM_BACKOFF_BASE_SECONDS,
                    settings.LLM_BACKOFF_MAX_SECONDS,
                    settings.LLM_BACKOFF_JITTER_SECONDS,
                )
                logger.warning(
                    "Transient LLM failure, backing off",
                    extra={
                        "event": "llm_transient_retry",
                        "attempt": transient_failures,
                        "delay_seconds": delay,
                        "error": str(exc),
                    },
                )
                await asyncio.sleep(delay)
                continue

            last_raw = raw_text[:1000]
            try:
                validated = _parse_and_validate(raw_text)
                return LLMQualificationResult(
                    output=validated,
                    model_used=model_used,
                    attempts=total_attempts,
                    raw_response=last_raw,
                )
            except MalformedLLMOutputError as exc:
                correction_attempt += 1
                correction_feedback = str(exc)
                logger.warning(
                    "Malformed LLM response",
                    extra={
                        "event": "llm_malformed_retry",
                        "correction_attempt": correction_attempt,
                        "max_correction_attempts": max_correction_attempts,
                        "error": correction_feedback,
                        "raw_excerpt": last_raw[:200],
                    },
                )
                if correction_attempt >= max_correction_attempts:
                    raise MalformedLLMOutputError(
                        f"Malformed LLM output after {correction_attempt} attempts "
                        f"(1 initial + {max_correction_attempts - 1} self-correction retries): "
                        f"{correction_feedback}",
                        raw_response=last_raw,
                        attempts=total_attempts,
                    ) from exc

        raise MalformedLLMOutputError(
            "Exhausted LLM qualification attempts",
            raw_response=last_raw,
            attempts=total_attempts,
        )

    if http_client is not None:
        return await _run(http_client)

    async with httpx.AsyncClient(timeout=settings.LLM_TIMEOUT_SECONDS) as client:
        return await _run(client)
