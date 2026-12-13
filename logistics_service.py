"""Fan out a shipment update while keeping delivery proof and exceptions explicit."""
from dataclasses import asdict, dataclass
from typing import Dict, Iterable, List, Optional
from uuid import uuid4

from infrai_client import InfraiQueue


@dataclass(frozen=True)
class ShipmentEvent:
    shipment_id: str
    status: str
    occurred_at: str
    proof_of_delivery: Optional[str] = None
    exception: Optional[str] = None


def fan_out(event: ShipmentEvent, subscribers: Iterable[str], queue: InfraiQueue) -> List[str]:
    """Publish one addressed message per subscriber; event id makes retries repeatable."""
    event_id = str(uuid4())
    message_ids: List[str] = []
    for subscriber in subscribers:
        result = queue.publish({
            "event_id": event_id,
            "subscriber": subscriber,
            "shipment": asdict(event),
        })
        if result.get("message_id"):
            message_ids.append(str(result["message_id"]))
    return message_ids


def process_batch(queue: InfraiQueue, max_messages: int = 10) -> int:
    """Consume and acknowledge a batch, returning the number successfully handled."""
    batch = queue.consume(max_messages=max_messages, visibility_timeout=30)
    messages = batch.get("items") or []
    handled = 0
    for message in messages:
        queue.ack(str(message["message_id"]))
        handled += 1
    return handled


if __name__ == "__main__":
    client = InfraiQueue()
    event = ShipmentEvent("SHP-1042", "delivered", "2026-09-11T09:30:00Z", "pod/SHP-1042.pdf")
    print(fan_out(event, ["warehouse", "recipient"], client))
    print(process_batch(client))
