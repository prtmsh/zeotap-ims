from __future__ import annotations

import logging
from datetime import datetime, timezone

try:
    from influxdb_client.client.influxdb_client_async import InfluxDBClientAsync
    from influxdb_client import Point, WritePrecision
    _INFLUX_AVAILABLE = True
except ImportError:
    InfluxDBClientAsync = None  # type: ignore
    Point = None  # type: ignore
    WritePrecision = None  # type: ignore
    _INFLUX_AVAILABLE = False

from app.core.config import get_settings
from app.core.retry import with_retry

log = logging.getLogger(__name__)


class InfluxStore:
    """Timeseries aggregations for signals/sec per component class."""

    def __init__(self) -> None:
        self._client = None
        self._lite = False
        self._lite_count: int = 0

    async def connect(self) -> None:
        s = get_settings()
        if s.mode == "lite" or not _INFLUX_AVAILABLE:
            self._lite = True
            log.info("influx in lite/no-op mode")
            return
        self._client = InfluxDBClientAsync(
            url=s.influx_url, token=s.influx_token, org=s.influx_org
        )
        log.info("influx connected")

    async def close(self) -> None:
        if self._client is not None:
            await self._client.close()

    @with_retry(attempts=3)
    async def write_signal(self, component_id: str, component_class: str, severity: str) -> None:
        if self._lite:
            self._lite_count += 1
            return
        s = get_settings()
        if self._client is None:
            return
        point = (
            Point("signals")
            .tag("component_id", component_id)
            .tag("component_class", component_class)
            .tag("severity", severity)
            .field("count", 1)
            .time(datetime.now(timezone.utc), WritePrecision.NS)
        )
        write_api = self._client.write_api()
        await write_api.write(bucket=s.influx_bucket, record=point)

    async def ping(self) -> bool:
        if self._lite:
            return True
        try:
            return bool(self._client and await self._client.ping())
        except Exception as e:  # noqa: BLE001
            log.warning("influx ping failed: %s", e)
            return False


influx_store = InfluxStore()
