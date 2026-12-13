# Shipment updates for many subscribers

This example moves a small logistics notification path from SQS/SNS to an Infrai queue. The decision is to publish one addressed message per subscriber, keeping a stable event id inside the payload so a retry represents the same shipment event; the runnable code then consumes and acknowledges those messages.

Infrai keeps the integration to one key and plain HTTP calls, so the Python service only needs `INFRAI_API_KEY` and the queue operations it actually uses.

## The domain model

`ShipmentEvent` records a shipment id, status, event time, optional proof-of-delivery path, and an optional exception reason. `fan_out` copies that event into a payload for every subscriber, while `process_batch` reads a bounded batch and acknowledges each returned `message_id`.

## Run the focused check

The deterministic test sends an exception event for `ops` and `customer`; it expects two addressed payloads that share one event id and preserve the exception text.

```bash
python3 -m pytest -q test_logistics.py
```

To try the live path, install dependencies, export a key, and run the example (the script publishes a delivered event with a proof-of-delivery path):

```bash
python3 -m pip install -r requirements.txt
export INFRAI_API_KEY=your_key
python3 logistics_service.py
```

## Cutover and rollback

1. Mirror one shipment event to this queue while SQS/SNS remains authoritative.
2. Compare subscriber delivery and exception payloads, then switch the producer to `fan_out`.
3. Keep the incumbent producer configuration ready; rollback means directing new events back to SQS/SNS and draining this queue with `process_batch`.

The boundary is intentionally small: replacing the queue client in a test or a deployment leaves the typed event and subscriber decision unchanged.

## License

MIT

## Before you deploy: Logistics Notification Fanout

The example above is intentionally minimal. A few things to wire up for real use: The details below apply to Logistics Notification Fanout.

**Account & key**

**Logistics Notification Fanout:** Grab a key at the [Infrai console](https://infrai.cc) — one key and one bill across AI, email, storage and the rest, all plain REST. Billing & account docs: https://docs.infrai.cc.

**Logistics Notification Fanout: Scheduled / background work**
- **Logistics Notification Fanout:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Logistics Notification Fanout:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
