from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import asyncio
import logging
import uuid
import copy
import math
import zoneinfo

import aiohttp

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.storage import Store
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator

from homeassistant.components.recorder import get_instance
from homeassistant.components.recorder.models import StatisticData, StatisticMetaData, StatisticMeanType
from homeassistant.components.recorder.statistics import (
    async_add_external_statistics,
    get_last_statistics,
)

DOMAIN = "eloverblik_nordpool"
ELOVERBLIK_BASE = "https://api.eloverblik.dk/customerapi/api"

# Nord Pool public API allows ~2 months of historical prices
_NORDPOOL_HISTORY_DAYS = 60

# Eloverblik holds up to ~3 years; cap initial backfill to avoid runaway loops
_MAX_BACKFILL_DAYS = 3 * 365

# Chunk size for Eloverblik timeseries calls (days per request)
_FETCH_CHUNK_DAYS = 180
_IMPORT_PAUSE = 30
_IDLE_PAUSE = 900
_REQUEST_PAUSE = 5

_DK_TZ = zoneinfo.ZoneInfo("Europe/Copenhagen")
_UTC = timezone.utc

_STORAGE_VERSION = 1

_LOGGER = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Integration lifecycle
# ---------------------------------------------------------------------------

async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    coordinator = EloverblikCoordinator(hass, entry)
    await coordinator.async_config_entry_first_refresh()
    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = coordinator
    await hass.config_entries.async_forward_entry_setups(entry, ["sensor"])
    coordinator.start_worker()
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    if not await hass.config_entries.async_unload_platforms(entry, ["sensor"]):
        return False
    coordinator = hass.data[DOMAIN].pop(entry.entry_id)
    await coordinator.stop_worker()
    return True


# ---------------------------------------------------------------------------
# Coordinator
# ---------------------------------------------------------------------------

class EloverblikCoordinator(DataUpdateCoordinator):
    """
    Hourly coordinator that maintains two parallel external statistic series:

      1. eloverblik_nordpool:consumption_<mp_id>  [kWh, sum]
         Full history from Eloverblik (up to 3 years).

      2. eloverblik_nordpool:total_cost_<mp_id>   [DKK, sum]
         Historical cost = consumption × (spot + fortjeneste + tariff) × VAT
         Covered as far back as Nord Pool's API allows (~60 days).

    Both series use independent watermarks persisted in HA storage so that
    restarts, token expiry, and re-installs never create gaps or double-counts.

    Energy Dashboard wiring
    ───────────────────────
    Settings → Energy → Grid consumption → Add consumption
      • Source:  eloverblik_nordpool:consumption_…
      • Cost:    "Use an entity tracking the total costs"
                 → eloverblik_nordpool:total_cost_…
    """

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        super().__init__(
            hass,
            _LOGGER,
            name=DOMAIN,
            update_interval=None,
        )
        self._entry = entry
        self._worker = None
        self._price_worker = None
        self._price_lock = asyncio.Lock()
        self._save_lock = asyncio.Lock()
        self._saved_snapshot = None
        self._loaded = False
        self._cache = {}
        self._access_token = None
        self._token_until = 0
        self.config = entry.data
        mp_id = entry.data["metering_point_id"]
        self.stat_id_consumption = f"{DOMAIN}:consumption_{mp_id}"
        self.stat_id_cost        = f"{DOMAIN}:total_cost_{mp_id}"

        self._store: Store = Store(
            hass,
            _STORAGE_VERSION,
            f"{DOMAIN}_watermarks_{entry.entry_id}",
        )
        # Loaded lazily on first update; keys: "consumption", "cost"
        self._watermarks: dict = {}
        self._recent_hourly_consumption: list[float | None] = [None] * 24

    # ------------------------------------------------------------------
    # Eloverblik auth
    # ------------------------------------------------------------------

    async def _get_access_token(self, session: aiohttp.ClientSession) -> str:
        if self._access_token and datetime.now(_UTC).timestamp() < self._token_until:
            return self._access_token
        headers = {"Authorization": f"Bearer {self.config['refresh_token']}"}
        _LOGGER.info("Eloverblik GET %s/token (credentials omitted)", ELOVERBLIK_BASE)
        async with session.get(f"{ELOVERBLIK_BASE}/token", headers=headers) as resp:
            _LOGGER.info("Eloverblik token response HTTP %s (body omitted)", resp.status)
            resp.raise_for_status()
            self._access_token = (await resp.json())["result"]
            self._token_until = datetime.now(_UTC).timestamp() + 23.5 * 3600
            return self._access_token

    # ------------------------------------------------------------------
    # Date helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _to_date(val) -> date | None:
        if val is None:
            return None
        try:
            return datetime.strptime(str(val)[:10], "%Y-%m-%d").date()
        except (ValueError, TypeError):
            return None

    
    def _update_recent_hourly(self, pts: list[tuple[datetime, float]]) -> None:
        """
        Side-effect of backfill: capture the most recently available day's
        24-hour consumption so HourlyConsumptionSensor can expose it to
        InfluxDB without a separate API call.
        """
        if not pts:
            return
        latest_date = max(utc_ts.astimezone(_DK_TZ).date() for utc_ts, _ in pts)
        hourly: list[float | None] = [None] * 24
        for utc_ts, kwh in pts:
            local_dt = utc_ts.astimezone(_DK_TZ)
            if local_dt.date() == latest_date:
                hourly[local_dt.hour] = (hourly[local_dt.hour] or 0) + kwh
        if any(v is not None for v in hourly):
            self._recent_hourly_consumption = hourly

    # ------------------------------------------------------------------
    # Eloverblik: fetch one date-range chunk
    # Returns list of (utc_start, kwh) sorted ascending.
    # ------------------------------------------------------------------

    async def _fetch_consumption_chunk(
        self,
        session: aiohttp.ClientSession,
        headers: dict,
        from_date: str,
        to_date: str,
    ) -> list[tuple[datetime, float]]:
        mp_body = {
            "meteringPoints": {
                "meteringPoint": [self.config["metering_point_id"]]
            }
        }
        start, end = date.fromisoformat(from_date), date.fromisoformat(to_date)
        if not start < end <= datetime.now(_DK_TZ).date():
            raise ValueError(f"Invalid consumption interval: {start} to {end}")
        url = f"{ELOVERBLIK_BASE}/meterdata/gettimeseries/{from_date}/{to_date}/Hour"
        correlation = str(uuid.uuid4())
        request_headers = {**headers, "Accept": "application/json",
                           "X-User-Correlation-ID": correlation}
        _LOGGER.info("Eloverblik POST %s body=%s correlation=%s", url, mp_body, correlation)
        async with session.post(url, headers=request_headers, json=mp_body) as resp:
            raw = await resp.text()
            server_id = resp.headers.get("X-Correlation-ID")
            # Never log authorization headers or token responses.
            for secret in (self.config.get("refresh_token"), self._access_token):
                if secret:
                    raw = raw.replace(secret, "[REDACTED]")
            _LOGGER.info("Eloverblik response POST %s HTTP %s correlation=%s server=%s",
                         url, resp.status, correlation, server_id)
            _LOGGER.debug("Eloverblik response body %s: %s", url, raw)
            if resp.status >= 400:
                _LOGGER.warning("Eloverblik HTTP failure %s status=%s body=%s", url, resp.status, raw[:4000])
            resp.raise_for_status()
            ts_data = await resp.json()
        result = ts_data.get("result") if isinstance(ts_data, dict) else None
        if not isinstance(result, list) or not result or not isinstance(result[0], dict) or result[0].get("success") is not True:
            _LOGGER.warning("Eloverblik API failure POST %s body=%s correlation=%s server=%s response=%s",
                            url, mp_body, correlation, server_id, raw[:4000])
            item = result[0] if isinstance(result, list) and result and isinstance(result[0], dict) else {}
            if str(item.get("errorCode")) in ("30015", "30018"):
                _LOGGER.info("No data for %s–%s (Eloverblik %s); will recheck as needed", from_date, to_date, item.get("errorCode"))
                return []
            raise RuntimeError(f"Eloverblik error {item.get('errorCode')}: {item.get('errorText')} | POST {url}")

        market_doc = result[0].get("MyEnergyData_MarketDocument") or {}
        time_series = market_doc.get("TimeSeries") or []
        if not time_series:
            return []

        points_out: list[tuple[datetime, float]] = []

        for ts in time_series:
            if ts.get("measurement_Unit.name") != "KWH":
                continue
            period = ts.get("Period", [])
            if isinstance(period, dict):
                period = [period]
            for p in period:
                if p.get("resolution") != "PT1H":
                    continue
                interval_start = (p.get("timeInterval") or {}).get("start")
                try:
                    base = datetime.fromisoformat(str(interval_start).replace("Z", "+00:00"))
                    if base.tzinfo is None:
                        raise ValueError("Missing timezone")
                    base = base.astimezone(_UTC)
                    end = datetime.fromisoformat(str(p["timeInterval"]["end"]).replace("Z", "+00:00"))
                    if end.tzinfo is None or end <= base:
                        raise ValueError("Invalid period end")
                except (ValueError, TypeError, KeyError):
                    _LOGGER.warning("Invalid Eloverblik period start: %s", interval_start)
                    continue
                pts = p.get("Point", [])
                if isinstance(pts, dict):
                    pts = [pts]
                for pt in pts:
                    try:
                        quality = pt.get("out_Quantity.quality")
                        if quality not in ("A01", "A03", "A04"):
                            _LOGGER.debug("Skipping Eloverblik point quality %s", quality)
                            continue
                        pos = int(pt.get("position", 0))
                        kwh = float(pt["out_Quantity.quantity"])
                        if pos < 1 or not math.isfinite(kwh):
                            continue
                        utc_start = base + timedelta(hours=pos - 1)
                        if utc_start < end:
                            points_out.append((utc_start, kwh))
                    except (KeyError, ValueError, TypeError):
                        continue

        return sorted(points_out, key=lambda x: x[0])
    
    # ------------------------------------------------------------------
    # Tariff helpers — date-aware so historical cost uses correct rates
    # ------------------------------------------------------------------

    def _is_active_on(self, charge: dict, target: date) -> bool:
        """Return True if this tariff/fee was valid on target date."""
        valid_from = self._to_date(charge.get("validFromDate"))
        valid_to   = self._to_date(charge.get("validToDate"))
        if valid_from and valid_from > target:
            return False
        if valid_to and valid_to < target:
            return False
        return True

    def _prices_to_hourly(self, prices: list[dict]) -> list[float] | None:
        if not prices:
            return None
        if len(prices) == 1:
            return [float(prices[0]["price"])] * 24
        hourly = [0.0] * 24
        if len(prices) == 24:
            for e in prices:
                pos = int(e["position"]) - 1
                hourly[pos] = float(e["price"])
            return hourly
        for e in prices:
            pos = int(e["position"]) - 1
            if 0 <= pos < 24:
                hourly[pos] = float(e["price"])
        last = 0.0
        for h in range(24):
            if hourly[h] != 0.0:
                last = hourly[h]
            else:
                hourly[h] = last
        return hourly

    def _parse_charges_for_date(
        self, charges_data: dict, target: date
    ) -> list[float]:
        """
        Return a 24-element list of grid charges (DKK/kWh) valid on target date.
        Includes both tariffs and fees (afgifter).
        """
        combined = [0.0] * 24
        try:
            result = charges_data["result"][0]["result"]
        except (KeyError, IndexError, TypeError):
            return combined
        for group in ("tariffs", "fees"):
            for charge in result.get(group, []):
                if not self._is_active_on(charge, target):
                    continue
                hourly = self._prices_to_hourly(charge.get("prices", []))
                if hourly is None:
                    continue
                for h in range(24):
                    combined[h] += hourly[h]
        return [round(v, 6) for v in combined]

    # today's tariffs (for live price sensor)

    # ------------------------------------------------------------------
    # Nord Pool price fetch (hourly, via action API)
    # ------------------------------------------------------------------

    def _nordpool_area(self) -> str:
        entry = self.hass.config_entries.async_get_entry(
            self.config["nordpool_config_entry_id"]
        )
        if not entry:
            raise UpdateFailed("Linked Nord Pool config entry not found")
        areas = entry.data.get("areas", [])
        if not areas:
            raise UpdateFailed("Nord Pool config entry has no areas configured")
        return areas[0]
    
        

    # ------------------------------------------------------------------
    # Price adjustment
    # ------------------------------------------------------------------



    # ------------------------------------------------------------------
    # External statistics helpers
    # ------------------------------------------------------------------

    async def _get_last_stat(
        self, stat_id: str
    ) -> tuple[float, datetime | None]:
        """
        Return (last_sum, last_utc_timestamp) for a statistic series.
        Both are used to continue cumulative sums without double-counting.
        """
        recorder = get_instance(self.hass)
        if recorder is None:
            return 0.0, None
        stats = await recorder.async_add_executor_job(
            lambda: get_last_statistics(
                self.hass, 1, stat_id, True, {"sum", "state"}
            )
        )
        if not stats or stat_id not in stats:
            return 0.0, None
        entries = stats[stat_id]
        if not entries or not isinstance(entries[0], dict):
            return 0.0, None
        entry = entries[0]
        last_sum = float(entry.get("sum") or 0.0)
        last_ts: datetime | None = None
        raw = entry.get("start")
        if raw is not None:
            try:
                if isinstance(raw, (int, float)):
                    last_ts = datetime.fromtimestamp(float(raw), tz=_UTC)
                elif isinstance(raw, datetime):
                    last_ts = raw.astimezone(_UTC)
                elif isinstance(raw, str):
                    last_ts = datetime.fromisoformat(raw).astimezone(_UTC)
                elif isinstance(raw, str):
                    last_ts = datetime.fromisoformat(raw).astimezone(_UTC)
            except (OSError, OverflowError, ValueError):
                pass
        return last_sum, last_ts

    def _make_metadata(
        self, stat_id: str, name: str, unit: str
    ) -> StatisticMetaData:
        return StatisticMetaData(
            has_mean=False,
            has_sum=True,
            mean_type=StatisticMeanType.NONE,
            name=name,
            source=DOMAIN,
            statistic_id=stat_id,
            unit_of_measurement=unit,
            unit_class="energy" if unit == "kWh" else None,
        )

    def _build_stat_rows(
        self,
        points: list[tuple[datetime, float]],
        initial_sum: float,
        last_ts: datetime | None,
    ) -> tuple[list[StatisticData], float, datetime | None]:
        """
        Convert (utc_datetime, value) pairs into StatisticData rows.
        Filters out any point at or before last_ts to prevent double-counting.
        Returns (rows, new_running_sum, new_last_ts).
        """
        rows: list[StatisticData] = []
        running = initial_sum
        new_last = last_ts

        for utc_start, value in sorted(points, key=lambda x: x[0]):
            if new_last is not None and utc_start <= new_last:
                continue
            running = round(running + round(value, 4), 4)
            rows.append(StatisticData(
                start=utc_start,
                state=round(value, 4),
                sum=round(running, 4),
            ))
            new_last = utc_start

        return rows, running, new_last

    async def _insert(
        self,
        stat_id: str,
        name: str,
        unit: str,
        points: list[tuple[datetime, float]],
        initial_sum: float,
        last_ts: datetime | None,
    ) -> tuple[float, datetime | None]:
        """Insert points, returning updated (running_sum, last_ts)."""
        rows, new_sum, new_last = self._build_stat_rows(
            points, initial_sum, last_ts
        )
        if rows:
            async_add_external_statistics(
                self.hass,
                self._make_metadata(stat_id, name, unit),
                rows,
            )
            _LOGGER.debug(
                "Inserted %d rows into %s (sum now %.3f %s)",
                len(rows), stat_id, new_sum, unit,
            )
        return new_sum, new_last

    # ------------------------------------------------------------------
    # Watermark persistence
    # ------------------------------------------------------------------

    async def _load_watermarks(self) -> None:
        data = await self._store.async_load()
        self._watermarks = data or {}
        self._cache = self._watermarks.setdefault("cache", {})
        self._recent_hourly_consumption = self._cache.get("recent", [None] * 24)
        # Migrate pending cost dates, not the duplicated consumption payload.
        pending = self._cache.pop("consumption", {})
        dirty = set(self._cache.pop("v4_cost_dirty", [])) | set(pending)
        self._cache.setdefault("v5_cost_dates", [])
        self._cache["v5_cost_dates"] = sorted(dirty | set(self._cache["v5_cost_dates"]))
        self._loaded = True

    async def _save_watermarks(self) -> None:
        async with self._save_lock:
            snapshot = copy.deepcopy(self._watermarks)
            if snapshot != self._saved_snapshot:
                await self._store.async_save(snapshot)
                self._saved_snapshot = snapshot

    # All network work is owned by one cancellable worker.
    def start_worker(self):
        self._worker = self._entry.async_create_background_task(
            self.hass, self._run_worker(), "eloverblik_nordpool_import")

        self._price_worker = self._entry.async_create_background_task(
            self.hass, self._run_price_worker(), "eloverblik_nordpool_prices")

    async def _run_price_worker(self):
        while True:
            try:
                now = datetime.now(_DK_TZ)
                for day in (now.date(), now.date()+timedelta(days=1)):
                    if day > now.date() and now.hour < 13:
                        continue
                    try:
                        await self._prices(day, self._nordpool_area())
                    except Exception as err:
                        _LOGGER.debug("Price update for %s: %s", day, err)
                await self.async_request_refresh()
            except Exception:
                _LOGGER.exception("Price refresh failed")
            await asyncio.sleep(max(1, 900 - datetime.now(_UTC).timestamp() % 900))

    async def stop_worker(self):
        if self._price_worker:
            self._price_worker.cancel()
            await asyncio.gather(self._price_worker, return_exceptions=True)
        if self._worker:
            self._worker.cancel()
            await asyncio.gather(self._worker, return_exceptions=True)

    @staticmethod
    def _hours(day):
        start = datetime.combine(day, datetime.min.time(), _DK_TZ).astimezone(_UTC)
        end = datetime.combine(day + timedelta(days=1), datetime.min.time(), _DK_TZ).astimezone(_UTC)
        return [start + timedelta(hours=i) for i in range(int((end-start).total_seconds()/3600))]

    async def _prices(self, day, area):
        async with self._price_lock:
            return await self._prices_locked(day, area)

    async def _prices_locked(self, day, area):
        key = day.isoformat()
        cache = self._cache.setdefault("prices", {})
        if key in cache:
            return cache[key]
        response = await self.hass.services.async_call(
            "nordpool", "get_prices_for_date",
            {"config_entry": self.config["nordpool_config_entry_id"],
             "date": key, "areas": [area], "currency": "DKK"},
            blocking=True, return_response=True)
        slots = {}
        for item in response.get(area, []):
            start = datetime.fromisoformat(item["start"]).astimezone(_UTC)
            end = datetime.fromisoformat(item["end"]).astimezone(_UTC)
            price = float(item["price"]) / 1000
            if not math.isfinite(price) or end-start not in (timedelta(hours=1), timedelta(minutes=15)):
                continue
            while start < end:
                slots[start.isoformat()] = price
                start += timedelta(minutes=15)
        expected = [(h+timedelta(minutes=m)).isoformat() for h in self._hours(day) for m in (0,15,30,45)]
        if not all(k in slots for k in expected):
            raise RuntimeError(f"Incomplete Nord Pool prices for {key}")
        cache[key] = {k: slots[k] for k in expected}
        await self._save_watermarks()
        return cache[key]

    async def _run_worker(self):
        delay = 60
        while True:
            try:
                active = await self._network_cycle()
                delay = 60
                await self.async_request_refresh()
                await asyncio.sleep(30 if active else 3600)
            except asyncio.CancelledError:
                raise
            except Exception as err:
                if isinstance(err, aiohttp.ClientResponseError):
                    if err.status == 401:
                        self._access_token = None
                    if err.status in (429, 503):
                        try:
                            delay = max(delay, int(err.headers.get("Retry-After", 0)))
                        except (ValueError, TypeError, AttributeError):
                            pass
                _LOGGER.warning("V6 import failed: %s; retry in %s seconds", err, delay)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 900)

    @staticmethod
    def _merge_rows(existing, replacements):
        """Preserve the cumulative baseline and rewrite only the changed suffix."""
        candidates = {h: round(v, 4) for h, v in replacements.items()}
        changed = [h for h, v in candidates.items()
                   if h not in existing or abs(v-existing[h]["state"]) > 0.00005]
        if not changed:
            return []
        start = min(changed)
        earlier = [h for h in existing if h < start]
        if earlier:
            running = existing[max(earlier)]["sum"]
        elif existing:
            first = existing[min(existing)]
            running = first["sum"] - first["state"]
        else:
            running = 0.0
        rows = []
        for h in sorted(set(existing) | set(candidates)):
            if h < start:
                continue
            value = candidates[h] if h in candidates else existing[h]["state"]
            running = round(running + value, 4)
            rows.append(StatisticData(start=h, state=value, sum=running))
        return rows

    async def _reconcile(self, stat_id, name, unit, replacements):
        if not replacements:
            return
        recorder = get_instance(self.hass)
        last_sum, last = await self._get_last_stat(stat_id)
        if last is None or min(replacements) > last:
            await self._insert(stat_id, name, unit, list(replacements.items()), last_sum, last)
            return
        # Include every later row and one preceding anchor, even for old gaps.
        count = max(2, int((last-min(replacements)).total_seconds()/3600)+2)
        stats = await recorder.async_add_executor_job(
            lambda: get_last_statistics(self.hass, count, stat_id, True, {"sum", "state"}))
        existing = {}
        for row in stats.get(stat_id, []):
            raw = row["start"]
            stamp = (datetime.fromtimestamp(raw, _UTC) if isinstance(raw, (int,float))
                     else raw.astimezone(_UTC) if isinstance(raw, datetime)
                     else datetime.fromisoformat(raw).astimezone(_UTC))
            if row.get("state") is None or row.get("sum") is None:
                raise RuntimeError("Cannot reconcile statistics without state and sum")
            existing[stamp] = row
        if not existing or max(existing) != last:
            raise RuntimeError("Incomplete recorder snapshot; retrying")
        rows = self._merge_rows(existing, replacements)
        if rows:
            async_add_external_statistics(self.hass, self._make_metadata(stat_id,name,unit), rows)
            _LOGGER.info("Reconciliation queued for %s: %s rewritten rows", stat_id,len(rows))

    async def _recorded_values(self, stat_id, start, end):
        """Read an interval from Recorder, including sparse historical rows."""
        _, last = await self._get_last_stat(stat_id)
        if last is None or last < start:
            return {}
        count = int((last-start).total_seconds() // 3600)+1
        stats = await get_instance(self.hass).async_add_executor_job(
            lambda: get_last_statistics(self.hass, count, stat_id, True, {"state", "sum"}))
        result = {}
        for row in stats.get(stat_id, []):
            raw = row["start"]
            stamp = (datetime.fromtimestamp(raw, _UTC) if isinstance(raw, (int,float))
                     else raw.astimezone(_UTC) if isinstance(raw, datetime)
                     else datetime.fromisoformat(raw).astimezone(_UTC))
            if start <= stamp < end and row.get("state") is not None:
                result[stamp] = float(row["state"])
        return result

    async def _network_cycle(self):
        now = datetime.now(_DK_TZ)
        today = now.date()
        horizon = today-timedelta(days=_NORDPOOL_HISTORY_DAYS)
        oldest = today-timedelta(days=_MAX_BACKFILL_DAYS)
        area = self._nordpool_area()
        suffix = self.config["metering_point_id"][-4:]
        gaps = self._cache.setdefault("v4_missing_days", {})
        dirty = set(self._cache.get("v5_cost_dates", []))
        _, last = await self._get_last_stat(self.stat_id_consumption)
        _, cost_last = await self._get_last_stat(self.stat_id_cost)
        cursor = self._to_date(self._cache.get("v4_scan_cursor")) or (last.astimezone(_DK_TZ).date() if last else oldest)
        cursor = max(oldest, min(cursor, today))
        # Seed missing cost history once, including a partially imported last day.
        if not self._cache.get("v5_cost_seeded"):
            day = max(horizon, cost_last.astimezone(_DK_TZ).date() if cost_last else horizon)
            while day < today:
                dirty.add(day.isoformat())
                day += timedelta(days=1)
            self._cache["v5_cost_seeded"] = True
        self._cache["v5_cost_dates"] = sorted(dirty)
        for key in list(gaps):
            if key < oldest.isoformat():
                del gaps[key]
        recent_due = now.timestamp() >= self._cache.get("v5_recent_at", 0)
        due = []
        for key, info in gaps.items():
            day = date.fromisoformat(key)
            age = (today-day).days
            interval = 86400 if age <= 30 else 604800 if age <= 90 else 2592000
            if 7 < age <= _MAX_BACKFILL_DAYS and now.timestamp()-info["checked"] >= interval:
                due.append((info["checked"], day))
        failures = []
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90)) as session:
            if recent_due or cursor < today or due or self._cache.get("charges_date") != today.isoformat():
                token = await self._get_access_token(session)
                headers = {"Authorization": f"Bearer {token}", "Content-Type":"application/json"}
                async def fetch(start, end):
                    try:
                        pts = dict(await self._fetch_consumption_chunk(session, headers, start.isoformat(), end.isoformat()))
                    except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, ValueError) as err:
                        if isinstance(err, aiohttp.ClientResponseError) and err.status in (401,429,503):
                            raise
                        failures.append(err)
                        _LOGGER.warning("V6 consumption %s to %s failed: %s", start,end,err)
                        return False
                    values = {}
                    compare_start = max(start, horizon)
                    recorded = (await self._recorded_values(self.stat_id_consumption,
                                self._hours(compare_start)[0], self._hours(end)[0])
                                if compare_start < end else {})
                    day = start
                    while day < end:
                        hours = self._hours(day)
                        daily = {h:pts[h] for h in hours if h in pts}
                        values.update(daily)
                        missing = [h.isoformat() for h in hours if h not in daily]
                        if missing:
                            gaps[day.isoformat()] = {"hours":missing,"checked":now.timestamp()}
                        else:
                            gaps.pop(day.isoformat(),None)
                        if day >= horizon and any(h not in recorded or abs(round(v, 4)-recorded[h]) > 0.00005 for h, v in daily.items()):
                            dirty.add(day.isoformat())
                            self._cache.get("v5_cost_attempts", {}).pop(day.isoformat(), None)
                        day += timedelta(days=1)
                    # Persist cost work before committing consumption, so a restart can recover.
                    self._cache["v5_cost_dates"] = sorted(dirty)
                    await self._save_watermarks()
                    await self._reconcile(self.stat_id_consumption,f"Eloverblik consumption (…{suffix})","kWh",values)
                    await get_instance(self.hass).async_block_till_done()
                    if values:
                        _, latest = await self._get_last_stat(self.stat_id_consumption)
                        if latest and max(values).astimezone(_DK_TZ).date() == latest.astimezone(_DK_TZ).date():
                            self._update_recent_hourly(list(values.items()))
                            self._cache["recent"] = self._recent_hourly_consumption
                    await self._save_watermarks()
                    await asyncio.sleep(_REQUEST_PAUSE)
                    return True
                if recent_due:
                    recent_start = today-timedelta(days=7)
                    if await fetch(recent_start,today):
                        self._cache["v5_recent_at"] = now.timestamp()+3600
                        if cursor >= recent_start:
                            cursor = today
                    else:
                        # Preserve the known working single-day request as a fallback.
                        await fetch(today-timedelta(days=1),today)
                if cursor < today-timedelta(days=7):
                    # Discover available history during the import itself. Empty
                    # ranges do not prove that earlier/later measurements are absent.
                    end = min(cursor+timedelta(days=_FETCH_CHUNK_DAYS),today-timedelta(days=7))
                    if await fetch(cursor,end):
                        cursor = end
                if due and cursor >= today-timedelta(days=7):
                    day = min(due)[1]
                    await fetch(day,day+timedelta(days=1))
                self._cache["v4_scan_cursor"] = cursor.isoformat()
                await self._save_watermarks()
                if self._cache.get("charges_date") != today.isoformat():
                    url = f"{ELOVERBLIK_BASE}/meteringpoints/meteringpoint/getcharges"
                    body = {"meteringPoints":{"meteringPoint":[self.config["metering_point_id"]]}}
                    try:
                        _LOGGER.info("Eloverblik POST %s body=%s",url,body)
                        async with session.post(url,headers=headers,json=body) as resp:
                            resp.raise_for_status()
                            charges = await resp.json()
                        if not charges.get("result") or charges["result"][0].get("success") is False:
                            raise RuntimeError("Invalid tariff response")
                        self._cache.update(charges=charges,charges_date=today.isoformat())
                    except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError) as err:
                        failures.append(err)
        charges = self._cache.get("charges")
        if charges:
            markup = float(self.config.get("fortjeneste") or 0)
            vat = 1+float(self.config.get("vat_percent",25))/100
            costs = {}
            done = set()
            attempts = self._cache.setdefault("v5_cost_attempts", {})
            eligible = [k for k in dirty if now.timestamp() >= attempts.get(k, 0)]
            batch = sorted(eligible, reverse=True)[:10]
            valid_days = [date.fromisoformat(k) for k in batch if horizon <= date.fromisoformat(k) < today]
            recorded = (await self._recorded_values(self.stat_id_consumption,
                        self._hours(min(valid_days))[0], self._hours(max(valid_days)+timedelta(days=1))[0])
                        if valid_days else {})
            for key in batch:
                attempts[key] = now.timestamp()+3600
                day = date.fromisoformat(key)
                if day < horizon or day >= today:
                    done.add(key)
                    continue
                hours = self._hours(day)
                values = {h: recorded[h] for h in hours if h in recorded}
                if not values:
                    continue
                try:
                    slots = await self._prices(day,area)
                    grid = self._parse_charges_for_date(charges,day)
                    daily = {h:v*(sum(slots[(h+timedelta(minutes=m)).isoformat()] for m in (0,15,30,45))/4+markup+grid[h.astimezone(_DK_TZ).hour])*vat for h,v in values.items()}
                    costs.update(daily)
                    done.add(key)
                except Exception as err:
                    _LOGGER.warning("V6 cost waiting for %s: %s",key,err)
            await self._reconcile(self.stat_id_cost,f"Eloverblik total cost (…{suffix})","DKK",costs)
            await get_instance(self.hass).async_block_till_done()
            dirty -= done
            for key in done:
                attempts.pop(key, None)
        self._cache["v5_cost_dates"] = sorted(dirty)
        for key in list(self._cache.get("prices",{})):
            if key < horizon.isoformat():
                del self._cache["prices"][key]
        for key,stat in (("consumption",self.stat_id_consumption),("cost",self.stat_id_cost)):
            _, stamp = await self._get_last_stat(stat)
            self._watermarks[key] = stamp.astimezone(_DK_TZ).date().isoformat() if stamp else None
        await self._save_watermarks()
        _LOGGER.info("V6 scan=%s; missing days=%s; pending cost dates=%s",cursor,len(gaps),len(dirty))
        if failures:
            raise failures[0]
        return cursor < today-timedelta(days=7) or any(now.timestamp() >= self._cache.get("v5_cost_attempts", {}).get(k, 0) for k in dirty) and bool(charges)

    async def _async_update_data(self):
        if not self._loaded:
            await self._load_watermarks()
        now = datetime.now(_DK_TZ)
        today = now.date()
        charges = self._cache.get("charges")
        markup = float(self.config.get("fortjeneste") or 0)
        vat = 1+float(self.config.get("vat_percent",25))/100
        def grid(day):
            return self._parse_charges_for_date(charges, day) if charges else [None]*24
        def adjusted(day):
            tariffs = grid(day)
            slots = self._cache.get("prices", {}).get(day.isoformat(), {})
            buckets = [[] for _ in range(24)]
            for key, price in slots.items():
                hour = datetime.fromisoformat(key).astimezone(_DK_TZ).hour
                if tariffs[hour] is not None:
                    buckets[hour].append((price+markup+tariffs[hour])*vat)
            return [round(sum(b)/len(b),6) if b else None for b in buckets]
        tariffs = grid(today)
        slot = now.astimezone(_UTC).replace(minute=now.minute//15*15, second=0, microsecond=0)
        spot = self._cache.get("prices", {}).get(today.isoformat(), {}).get(slot.isoformat())
        current = None if spot is None or tariffs[now.hour] is None else round((spot+markup+tariffs[now.hour])*vat,6)
        return {"today_prices": adjusted(today), "tomorrow_prices": adjusted(today+timedelta(days=1)),
                "hourly_grid_tariff": tariffs, "current_grid_tariff": tariffs[now.hour],
                "current_adjusted_price": current, "current_hour": now.hour,
                "today_hourly_consumption": self._recent_hourly_consumption,
                "consumption_watermark": self._watermarks.get("consumption"),
                "cost_watermark": self._watermarks.get("cost"),
                "stat_id_consumption": self.stat_id_consumption, "stat_id_cost": self.stat_id_cost}
