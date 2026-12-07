"""Failure alerting: durable JSONL log plus an optional webhook."""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

from .config import Settings


@dataclass(frozen=True)
class Alert:
    run_id: str
    severity: str
    phase: str
    message: str
    partition: str | None = None
    detail: str | None = None
    created_at: str = ""

    def to_dict(self) -> dict[str, object]:
        payload = asdict(self)
        if not payload["created_at"]:
            payload["created_at"] = datetime.now(timezone.utc).isoformat()
        return payload


class Alerter(Protocol):
    def send(self, alert: Alert) -> None: ...


class JsonlAlerter:
    """Append alerts to a JSONL file and echo a one-line notice to stderr."""

    def __init__(self, path: Path | str) -> None:
        self.path = Path(path)

    def send(self, alert: Alert) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        record = alert.to_dict()
        with open(self.path, "a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
        print(
            f"[ALERT][{record['severity']}] phase={record['phase']} "
            f"partition={record['partition'] or '-'} {record['message']}",
            file=sys.stderr,
        )


class WebhookAlerter:
    """POST the alert as JSON to an ops webhook (5 second timeout)."""

    def __init__(self, url: str, timeout: float = 5.0) -> None:
        self.url = url
        self.timeout = timeout

    def send(self, alert: Alert) -> None:
        body = json.dumps(alert.to_dict(), ensure_ascii=False).encode("utf-8")
        request = urllib.request.Request(
            self.url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                response.read()
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            print(f"[ALERT-DELIVERY-FAILED] {self.url}: {exc}", file=sys.stderr)


class MultiAlerter:
    def __init__(self, *sinks: Alerter) -> None:
        self.sinks = list(sinks)

    def send(self, alert: Alert) -> None:
        for sink in self.sinks:
            try:
                sink.send(alert)
            except Exception as exc:  # never let alerting mask the original failure
                print(f"[ALERT-SINK-FAILED] {type(sink).__name__}: {exc}", file=sys.stderr)


def build_alerter(settings: Settings) -> Alerter:
    sinks: list[Alerter] = [JsonlAlerter(settings.alert_log)]
    if settings.alert_webhook:
        sinks.append(WebhookAlerter(settings.alert_webhook))
    return MultiAlerter(*sinks)
