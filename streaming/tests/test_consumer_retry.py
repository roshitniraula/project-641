"""Retry behaviour of streaming/consumer.py (S1), with fake Kafka and stores.

    python -m pytest -q streaming/tests
"""

import logging
import sys
from pathlib import Path

import pytest
from cassandra import InvalidRequest, UnresolvableContactPoints
from cassandra.cluster import NoHostAvailable
from kafka import TopicPartition
from kafka import errors as kafka_errors
from sqlalchemy.exc import OperationalError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import consumer  # noqa: E402


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    slept = []
    monkeypatch.setattr(consumer.time, "sleep", slept.append)
    # keep_alive() measures its wait with monotonic(); advance it by whatever was "slept"
    monkeypatch.setattr(consumer.time, "monotonic", lambda: sum(slept))
    return slept


class FakeConsumer:
    def __init__(self, polls=None):
        self.assigned = {"tp0", "tp1"}
        self.paused = set()
        self.polls = list(polls or [])
        self.poll_count = 0
        self.seeks = []
        self.events = []

    def assignment(self):
        return set(self.assigned)

    def pause(self, *tps):
        self.paused |= set(tps)
        self.events.append("pause")

    def resume(self, *tps):
        self.paused -= set(tps)
        self.events.append("resume")

    def poll(self, timeout_ms=0):
        self.poll_count += 1
        return self.polls.pop(0) if self.polls else {}

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))


class Msg:
    def __init__(self, offset):
        self.offset = offset


class FakeSink:
    """write() raises each queued error in turn, then succeeds."""

    def __init__(self, errors):
        self.errors = list(errors)
        self.batches = []
        self.connects = 0

    def write(self, by_topic):
        self.batches.append(by_topic)
        if self.errors:
            raise self.errors.pop(0)

    def connect(self, backoff, wait=None):
        self.connects += 1


def test_backoff_doubles_to_the_cap_and_resets():
    b = consumer.Backoff(cap=10)
    assert [b.next() for _ in range(6)] == [1, 2, 4, 8, 10, 10]
    b.reset()
    assert b.next() == 1


def test_connect_retries_until_both_stores_open(monkeypatch, caplog, no_sleep):
    attempts = []

    def fake_open(self):
        attempts.append(1)
        if len(attempts) < 4:
            raise UnresolvableContactPoints("cassandra", 9042)

    monkeypatch.setattr(consumer.Sink, "_open", fake_open)
    caplog.set_level(logging.INFO, logger="consumer")
    consumer.Sink().connect(consumer.Backoff(cap=60))
    assert len(attempts) == 4
    assert no_sleep == [1, 2, 4]
    lines = [r.getMessage() for r in caplog.records]
    assert lines[0] == "store not ready (UnresolvableContactPoints: ('cassandra', 9042)); retrying in 1s"
    assert sum("store not ready" in line for line in lines) == 3
    assert lines[-1] == "stores connected"


def test_store_outage_keeps_the_batch_and_stays_in_the_group(no_sleep):
    batch = {"polymarket-trades": [{"record_id": "a"}]}
    sink = FakeSink([NoHostAvailable("down", {}), OperationalError("SELECT 1", {}, Exception("gone"))])
    kafka = FakeConsumer()
    backoff = consumer.Backoff(cap=60)

    consumer.write_until_done(sink, kafka, batch, backoff)

    assert sink.batches == [batch, batch, batch]      # the same batch, retried until written
    assert sink.connects == 2                          # reconnects after each failure
    assert kafka.events[0] == "pause" and kafka.events[-1] == "resume"
    assert kafka.paused == set()
    assert kafka.poll_count >= 3                       # polled while waiting (1 s + 2 s)
    assert backoff.next() == 1                         # reset after the write succeeded


def test_other_errors_still_raise():
    sink = FakeSink([InvalidRequest("bad column")])
    with pytest.raises(InvalidRequest):
        consumer.write_until_done(sink, FakeConsumer(), {}, consumer.Backoff())
    assert sink.connects == 0


def test_records_returned_during_a_wait_are_rewound_not_skipped():
    # a rebalance assigned an unpaused partition, so a keep-alive poll returned records
    kafka = FakeConsumer(polls=[{"tp2": [Msg(40), Msg(41)]}])
    consumer.keep_alive(kafka)(2)
    assert kafka.seeks == [("tp2", 40)]


def test_commit_failure_after_a_rebalance_is_logged_not_fatal(monkeypatch, caplog):
    class OneBatchConsumer(FakeConsumer):
        def poll(self, timeout_ms=0):
            self.poll_count += 1
            if self.poll_count == 1:
                return {TopicPartition("polymarket-trades", 0): [object()]}
            raise KeyboardInterrupt

        def commit(self):
            raise kafka_errors.CommitFailedError("rebalanced")

        def close(self):
            pass

    sink = FakeSink([])
    sink.close = lambda: None
    monkeypatch.setattr(consumer, "Sink", lambda: sink)
    monkeypatch.setattr(consumer, "connect_kafka", lambda backoff: OneBatchConsumer())
    monkeypatch.setattr(consumer, "decode", lambda m: {"record_id": "x"})
    monkeypatch.setattr(consumer.logging, "basicConfig", lambda **kw: None)
    caplog.set_level(logging.WARNING, logger="consumer")

    assert consumer.main() == 0
    assert len(sink.batches) == 1
    assert any("commit failed, batch will be re-delivered" in r.getMessage() for r in caplog.records)


def test_kafka_startup_retries(monkeypatch, no_sleep):
    calls = []

    def fake_kafka_consumer(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise kafka_errors.KafkaTimeoutError("Unable to bootstrap from ['kafka:29092']")
        return "consumer"

    monkeypatch.setattr(consumer, "KafkaConsumer", fake_kafka_consumer)
    assert consumer.connect_kafka(consumer.Backoff()) == "consumer"
    assert no_sleep == [1, 2]
