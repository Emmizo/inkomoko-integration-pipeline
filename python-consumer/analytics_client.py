"""
Analytics client (downstream sink) for the integration pipeline.

This is intentionally minimal for assessment purposes:
- If `ANALYTICS_ENDPOINT` is not set, we log payloads (so the pipeline runs without extra services).
- If `ANALYTICS_ENDPOINT` is set, we POST JSON to that endpoint with basic retry+backoff.

In the assignment context, this represents the Analytics System:
- REST POST e.g. `/analytics/data`
- or (optional) CSV upload (not implemented here; discussed in README).
"""

import json
import logging
import os
import time
from typing import Any, Dict, Optional

import requests


log = logging.getLogger("analytics_client")


class AnalyticsClient:
    """
    Minimal 'analytics' sink.

    - If ANALYTICS_ENDPOINT is set (e.g. http://localhost:9090/analytics/data), it will POST JSON.
    - Otherwise it will log the payload (assessment-friendly, no extra service required).
    """

    def __init__(
        self,
        endpoint: Optional[str] = None,
        timeout_seconds: float = 5.0,
        max_attempts: int = 4,
        backoff_seconds: float = 0.5,
    ) -> None:
        """
        Create an Analytics client.

        @param endpoint: target URL. If None, read from env ANALYTICS_ENDPOINT.
        @param timeout_seconds: HTTP timeout for each POST attempt.
        @param max_attempts: maximum attempts before failing.
        @param backoff_seconds: initial backoff (doubles each retry, capped).
        """
        self.endpoint = endpoint or os.getenv("ANALYTICS_ENDPOINT")
        self.timeout_seconds = timeout_seconds
        self.max_attempts = max_attempts
        self.backoff_seconds = backoff_seconds

    def send(self, payload: Dict[str, Any]) -> None:
        """
        Send a merged payload to the analytics system.

        Behavior:
        - If no endpoint is configured, log the payload (acts as a mock analytics sink).
        - If endpoint is configured, POST JSON with exponential backoff retry.

        Raises:
        - Exception if all attempts fail (so the caller can decide how to handle).
        """
        if not self.endpoint:
            log.info("Analytics sink (log only): %s", json.dumps(payload, separators=(",", ":"), sort_keys=True))
            return

        headers = {"Content-Type": "application/json"}
        attempt = 1
        delay = self.backoff_seconds

        while True:
            try:
                resp = requests.post(self.endpoint, json=payload, headers=headers, timeout=self.timeout_seconds)
                if 200 <= resp.status_code < 300:
                    log.info("Analytics POST succeeded status=%s", resp.status_code)
                    return
                raise RuntimeError(f"Analytics POST failed status={resp.status_code} body={resp.text[:200]}")
            except Exception as exc:
                if attempt >= self.max_attempts:
                    log.error("Analytics send failed after %s attempts: %s", attempt, exc)
                    raise
                log.warning("Analytics send attempt=%s failed: %s; retrying in %.2fs", attempt, exc, delay)
                time.sleep(delay)
                attempt += 1
                delay = min(delay * 2, 5.0)

