import json

from main import run

GOOD = json.dumps({"T": "t", "S": "NVDA", "i": 1, "p": 100.5, "s": 10})
BAD = json.dumps({"T": "t", "S": "NVDA", "i": 2, "p": 0, "s": 10})


class FakeMessage:
    def __init__(self, offset, value):
        self._offset, self._value = offset, value

    def error(self): return None
    def key(self): return b"NVDA"
    def value(self): return self._value.encode()
    def partition(self): return 0
    def offset(self): return self._offset


class FakeConsumer:
    def __init__(self, values):
        self.messages = [FakeMessage(n, v) for n, v in enumerate(values)]

    def subscribe(self, topics, on_assign): pass
    def poll(self, timeout): return self.messages.pop(0)


def test_bad_record_goes_to_the_dlq_and_reading_continues():
    consumer = FakeConsumer([GOOD, BAD, GOOD])
    dlq = []

    run(consumer, "trades", lambda raw, error: dlq.append((raw, error)),
        stop=lambda: not consumer.messages)

    [(raw, error)] = dlq
    assert raw == BAD
    assert "'p'" in str(error)
