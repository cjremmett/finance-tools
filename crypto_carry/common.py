from __future__ import annotations

from datetime import datetime
from typing import Any

import requests


class ScrapeError(RuntimeError):
    """Raised when Coinbase data cannot be fetched or parsed safely."""


def fetch_json(
    url: str,
    timeout_seconds: float,
    *,
    params: dict[str, str | int],
    missing_ok: bool = False,
) -> Any:
    try:
        response = requests.get(
            url,
            params=params,
            headers={
                "User-Agent": "finance-tools-crypto-carry/0.1 (+personal monitoring)",
                "Accept": "application/json",
                "Cache-Control": "no-cache",
            },
            timeout=timeout_seconds,
        )
        if missing_ok and response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()
    except (requests.RequestException, ValueError) as exc:
        raise ScrapeError(f"Coinbase request failed for {url}: {exc}") from exc


def parse_timestamp(value: str) -> datetime:
    try:
        timestamp = datetime.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise ScrapeError(f"invalid timestamp: {value!r}") from exc
    if timestamp.tzinfo is None:
        raise ScrapeError(f"timestamp requires a time zone: {value!r}")
    return timestamp
