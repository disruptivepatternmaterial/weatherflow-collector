"""Every column the collector writes must exist in weather.readings.

readings_columns.txt is the column list from SCHEMA.md in bowmanmtn-db. Update it when
a migration there changes the table.
"""

import os
import sys

HERE = os.path.dirname(__file__)
sys.path.insert(0, os.path.join(HERE, "..", "src"))
os.environ.setdefault("WEATHERFLOW_COLLECTOR_API_TOKEN", "test-token")

from storage.timescaledb import FIELD_TO_COLUMN, READING_COLUMNS  # noqa: E402


def test_written_columns_exist_in_the_table():
    with open(os.path.join(HERE, "readings_columns.txt")) as f:
        table = set(f.read().split())
    assert set(READING_COLUMNS) - table == set()
    assert set(FIELD_TO_COLUMN.values()) - set(READING_COLUMNS) == set()
