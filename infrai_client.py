"""Small, typed-enough HTTP client for the queue calls used by this example."""
import os
import time
from typing import Any, Dict, List

import requests


class InfraiError(RuntimeError):
    def __init__(self, code: str, detail: Any, status: int):
        super().__init__(f"{code}: {detail}")
        self.code, self.detail, self.status = code, detail, status


class InfraiQueue:
    def __init__(self, base_url: str = "https://api.infrai.cc"):
        self.base_url = base_url.rstrip("/")
        self.key = os.environ["INFRAI_API_KEY"]
        self.queue = os.environ.get("INFRAI_QUEUE", "shipment-updates")

    def _post(self, path: str, body: Dict[str, Any]) -> Dict[str, Any]:
        for attempt in range(4):
            response = requests.post(
                f"{self.base_url}{path}",
                json=body,
                headers={"Authorization": f"Bearer {self.key}"},
                timeout=20,
            )
            envelope = response.json()
            if response.status_code == 429:
                retry_after = response.headers.get("Retry-After")
                delay = float(retry_after) if retry_after else 2 ** attempt
                if attempt < 3:
                    time.sleep(delay)
                    continue
                error = envelope.get("error") or {}
                raise InfraiError(str(error.get("code", "RATE_LIMITED")), error, response.status_code)
            if not envelope.get("ok"):
                error = envelope.get("error") or {}
                raise InfraiError(str(error.get("code", "REQUEST_REJECTED")), error, response.status_code)
            return envelope.get("data") or {}
        raise InfraiError("RATE_LIMITED", {}, 429)

    def publish(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return self._post("/v1/queue/publish", {"queue": self.queue, "payload": payload})

    def consume(self, max_messages: int = 10, visibility_timeout: int = 30) -> Dict[str, Any]:
        return self._post("/v1/queue/consume", {"queue": self.queue, "max_messages": max_messages, "visibility_timeout": visibility_timeout})

    def ack(self, message_id: str) -> Dict[str, Any]:
        return self._post("/v1/queue/ack", {"queue": self.queue, "message_id": message_id})


infrai = InfraiQueue
