from logistics_service import ShipmentEvent, fan_out, process_batch


class FakeQueue:
    def __init__(self):
        self.payloads = []

    def publish(self, payload):
        self.payloads.append(payload)
        return {"message_id": f"m{len(self.payloads)}"}


def test_delivery_event_reaches_each_subscriber_with_proof_and_exception():
    queue = FakeQueue()
    event = ShipmentEvent("SHP-7", "exception", "2026-09-11T10:00:00Z", exception="address unavailable")
    ids = fan_out(event, ["ops", "customer"], queue)
    assert ids == ["m1", "m2"]
    assert [p["subscriber"] for p in queue.payloads] == ["ops", "customer"]
    assert queue.payloads[0]["shipment"]["exception"] == "address unavailable"
    assert queue.payloads[0]["event_id"] == queue.payloads[1]["event_id"]


def test_process_batch_acknowledges_consumed_items():
    class ConsumingQueue:
        def __init__(self):
            self.acked = []

        def consume(self, max_messages, visibility_timeout):
            assert (max_messages, visibility_timeout) == (2, 30)
            return {"items": [{"message_id": "m1"}, {"message_id": "m2"}]}

        def ack(self, message_id):
            self.acked.append(message_id)

    queue = ConsumingQueue()
    assert process_batch(queue, max_messages=2) == 2
    assert queue.acked == ["m1", "m2"]
