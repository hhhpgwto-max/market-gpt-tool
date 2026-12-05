"""Bounded, read-only service prewarming; never requests market data."""

import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener


HEALTH_URL = "https://market-gpt-tool.onrender.com/health"
CHINA_TIME = timezone(timedelta(hours=8))
REQUEST_TIMEOUT_SECONDS = 70
MAX_ATTEMPTS = 2
RETRY_DELAY_SECONDS = 5
MAX_RESPONSE_BYTES = 131_072


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def in_prewarm_window(now: datetime) -> bool:
    """Weekdays 08:45 <= local time < 15:30; holidays are not inferred."""
    if now.tzinfo is None:
        raise ValueError("A timezone-aware timestamp is required")
    local = now.astimezone(CHINA_TIME)
    minutes = local.hour * 60 + local.minute
    return local.weekday() < 5 and 8 * 60 + 45 <= minutes < 15 * 60 + 30


def request_health() -> dict:
    request = Request(
        HEALTH_URL,
        headers={"Accept": "application/json", "User-Agent": "Sentinel-Prewarm/1"},
    )
    with build_opener(NoRedirect()).open(
        request, timeout=REQUEST_TIMEOUT_SECONDS
    ) as response:
        if response.status != 200:
            raise ValueError("Unexpected health HTTP status")
        body = response.read(MAX_RESPONSE_BYTES + 1)
    if len(body) > MAX_RESPONSE_BYTES:
        raise ValueError("Health response exceeded limit")
    payload = json.loads(body)
    if not isinstance(payload, dict) or not (
        payload.get("ok") is True
        and payload.get("name") == "market-gpt-tool"
        and payload.get("service_status") == "up"
        and payload.get("ok_scope") == "service_process_and_protocol_entrypoint_only"
    ):
        raise ValueError("Response is not a healthy Sentinel process")
    return payload


def prewarm(*, force: bool = False, now=None, probe=None, sleep=None) -> int:
    now = now or (lambda: datetime.now(timezone.utc))
    probe = probe or request_health
    sleep = sleep or time.sleep
    for attempt in range(1, MAX_ATTEMPTS + 1):
        # Recheck on retries too: delayed jobs must not keep the service warm
        # outside the budgeted window. Manual acceptance is one bounded run.
        if not force and not in_prewarm_window(now()):
            print(json.dumps({"status": "skipped", "reason": "outside_prewarm_window"}))
            return 0
        try:
            probe()
        except (OSError, URLError, HTTPError, ValueError) as exc:
            print(
                json.dumps(
                    {
                        "status": "attempt_failed",
                        "attempt": attempt,
                        "error_type": type(exc).__name__,
                    }
                )
            )
            if attempt < MAX_ATTEMPTS:
                sleep(RETRY_DELAY_SECONDS)
        else:
            print(
                json.dumps(
                    {
                        "status": "ready",
                        "attempt": attempt,
                        "scope": "service_process_only",
                        "market_data_verified": False,
                    }
                )
            )
            return 0
    print(json.dumps({"status": "unavailable", "attempts": MAX_ATTEMPTS}))
    return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--force", action="store_true", help="One bounded manual check")
    raise SystemExit(prewarm(force=parser.parse_args().force))
