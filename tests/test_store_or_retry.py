# test_store_or_retry.py

"""
A failed write must raise so the event manager retries it, and a retry must not
store the raw row twice. Missing status values stay missing instead of becoming 0.

Run from the repository root:

    python3 -m pytest tests/ -v
"""

import asyncio
import os
import sys
from contextlib import asynccontextmanager
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

# config.py requires the API token at import time; no network calls are made
os.environ.setdefault("WEATHERFLOW_COLLECTOR_API_TOKEN", "test-token")

from event_manager import EventManager  # noqa: E402
from handlers.udp import UDPHandler  # noqa: E402
from storage.timescaledb import INSERT_READINGS_SQL, TimescaleDBStorage  # noqa: E402


class FakePool:
    """Commits when the block ends, discards when it raises, as psycopg_pool does."""

    def __init__(self, fail_readings):
        self.fail_readings = fail_readings
        self.stored = []

    @asynccontextmanager
    async def connection(self):
        pending = []

        async def executemany(sql, rows):
            if sql == INSERT_READINGS_SQL and self.fail_readings:
                self.fail_readings -= 1
                raise RuntimeError("database went away")
            pending.extend((sql, row) for row in rows)

        @asynccontextmanager
        async def cursor():
            yield mock.Mock(executemany=executemany)

        yield mock.Mock(cursor=cursor)
        self.stored.extend(pending)


def test_failed_write_is_retried_and_stored_once():
    async def run():
        storage = TimescaleDBStorage.__new__(TimescaleDBStorage)
        storage._ready, storage.metrics_by_client_type = True, {}
        storage.module_name = "timescaledb"
        storage.pool = FakePool(fail_readings=2)
        storage.event_manager = mock.Mock(publish=mock.AsyncMock())
        manager = EventManager()
        manager.retry_delay = 0
        manager.subscribe("influxdb_storage_event", storage)
        await manager.publish("influxdb_storage_event", {
            "measurement": "weatherflow_obs", "tags": {"serial_number": "ST-1"},
            "fields": {"timestamp": 1787887750, "air_temperature": 1.5}, "timestamp": 1787887750,
        })
        return storage.pool.stored

    assert len(asyncio.run(run())) == 2  # one raw row, one reading


def test_missing_device_status_values_are_not_zero():
    event_manager = mock.Mock(publish=mock.AsyncMock())
    status = {"serial_number": "ST-1", "timestamp": 1787887750, "voltage": 0}
    asyncio.run(UDPHandler(event_manager).handle_device_status({"data": status}))

    fields = next(
        call.args[1]["fields"] for call in event_manager.publish.await_args_list
        if call.args[1].get("measurement") == "weatherflow_device_status"
    )
    assert fields["voltage"] == 0
    assert fields.get("rssi") is None and fields.get("uptime") is None
