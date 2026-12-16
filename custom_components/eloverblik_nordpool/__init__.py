from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import asyncio
import logging
import math
import zoneinfo

import aiohttp

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.storage import Store
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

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
            update_interval=timedelta(minutes=1),
        )
        self._entry = entry
        self._worker = None
        self._loaded = False
        self._cache = {}
        self._access_token = None
        self._token_until = 0
        self._chunk_days = _FETCH_CHUNK_DAYS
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
        async with session.get(f"{ELOVERBLIK_BASE}/token", headers=headers) as resp:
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

    @staticmethod
    def _date_range(from_str: str, to_str: str) -> list[str]:
        """Return every date string from from_str to to_str inclusive."""
        out = []
        cur = datetime.strptime(from_str, "%Y-%m-%d").date()
        end = datetime.strptime(to_str, "%Y-%m-%d").date()
        while cur <= end:
            out.append(cur.strftime("%Y-%m-%d"))
            cur += timedelta(days=1)
        return out
    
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
        async with session.post(
            f"{ELOVERBLIK_BASE}/meterdata/gettimeseries"
            f"/{from_date}/{to_date}/Hour",
            headers=headers,
            json=mp_body,
        ) as resp:
            resp.raise_for_status()
            ts_data = await resp.json()

        if not isinstance(ts_data, dict):
            return []

        result = ts_data.get("result") or []
        if not result or not isinstance(result[0], dict):
            return []

        if result[0].get("success") is not True:
            code = result[0].get("errorCode")
            if code in (30015, 30018):
                _LOGGER.info("No data for %s–%s (Eloverblik %s); skipping", from_date, to_date, code)
                return []
            raise RuntimeError(f"Eloverblik error {code}: {result[0].get('errorText')}")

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
    def _parse_charges_today(self, charges_data: dict) -> list[float]:
        return self._parse_charges_for_date(
            charges_data, datetime.now(_DK_TZ).date()
        )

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
    
    def _get_nordpool_tz(self) -> zoneinfo.ZoneInfo:
        """Return timezone matching the configured Nord Pool area."""
        area = self._nordpool_area().upper()
        if area in ("FI", "EE", "LV", "LT"):
            return zoneinfo.ZoneInfo("Europe/Helsinki")
        # DK/NO/SE/others use CET/CEST
        return _DK_TZ
        
    async def _fetch_nordpool_prices(
        self, date_str: str, area: str
    ) -> list[float | None]:
        """
        Fetch spot prices for one date via nordpool.get_prices_for_date.

        Nord Pool has transitioned to 15-minute MTU so the response contains
        up to 96 entries per day (4 per hour).  We group by Copenhagen local
        hour and average the slots within each hour to produce a single
        DKK/kWh value per hour.

        Prices in the response are DKK/MWh — divided by 1000 for DKK/kWh.
        Raises RuntimeError if the action fails (e.g. tomorrow not yet published).
        """
        try:
            response = await self.hass.services.async_call(
                "nordpool",
                "get_prices_for_date",
                {
                    "config_entry": self.config["nordpool_config_entry_id"],
                    "date": date_str,
                },
                blocking=True,
                return_response=True,
            )
        except Exception as err:
            raise RuntimeError(
                f"nordpool.get_prices_for_date failed for {date_str}: {err}"
            ) from err

        if not response:
            raise RuntimeError(f"Empty response from Nord Pool for {date_str}")

        # Locate area data — try exact match then case-insensitive fallback
        area_data = response.get(area)
        if area_data is None:
            for key, val in response.items():
                if key.upper() == area.upper():
                    area_data = val
                    break

        if not area_data:
            raise RuntimeError(
                f"Area '{area}' not found in Nord Pool response for {date_str}. "
                f"Available keys: {list(response.keys())}"
            )

        # Bucket all 15-min (or hourly) slots by Copenhagen local hour,
        # then average to produce one DKK/kWh value per hour.
        buckets: dict[int, list[float]] = {}
        local_tz = self._get_nordpool_tz()
        for entry in area_data:
            try:
                start = datetime.fromisoformat(entry["start"])
                local_hour = start.astimezone(local_tz).hour
                price_kwh = float(entry["price"]) / 1000.0
                buckets.setdefault(local_hour, []).append(price_kwh)
            except (KeyError, ValueError, TypeError) as err:
                _LOGGER.debug("Skipping price entry %s: %s", entry, err)
                continue

        hourly: list[float | None] = [None] * 24
        for hour, prices in buckets.items():
            if 0 <= hour < 24 and prices:
                hourly[hour] = round(sum(prices) / len(prices), 6)

        filled = sum(1 for p in hourly if p is not None)
        _LOGGER.debug(
            "Nord Pool prices for %s: %d hours filled from %d slots",
            date_str, filled, len(area_data),
        )
        return hourly

    # ------------------------------------------------------------------
    # Price adjustment
    # ------------------------------------------------------------------

    def _adjust(
        self,
        spot: float | None,
        hour: int,
        grid: list[float],
        fortjeneste: float,
        vat: float,
    ) -> float | None:
        if spot is None:
            return None
        return round((float(spot) + fortjeneste + grid[hour % 24]) * vat, 6)

    def _adjust_list(self, raw, grid, fortjeneste, vat):
        return [self._adjust(p, h, grid, fortjeneste, vat) for h, p in enumerate(raw)]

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
            running += value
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
        self._loaded = True

    async def _save_watermarks(self) -> None:
        await self._store.async_save(self._watermarks)

    # All network work is owned by one cancellable worker.
    def start_worker(self):
        self._worker = self._entry.async_create_background_task(
            self.hass, self._run_worker(), "eloverblik_nordpool_import")

    async def stop_worker(self):
        if self._worker:
            self._worker.cancel()
            await asyncio.gather(self._worker, return_exceptions=True)

    @staticmethod
    def _hours(day):
        start = datetime.combine(day, datetime.min.time(), _DK_TZ).astimezone(_UTC)
        end = datetime.combine(day + timedelta(days=1), datetime.min.time(), _DK_TZ).astimezone(_UTC)
        return [start + timedelta(hours=i) for i in range(int((end-start).total_seconds()/3600))]

    async def _prices(self, day, area):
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
                before = tuple(self._watermarks.get(k) for k in ("consumption", "cost"))
                await self._network_cycle()
                delay = 60
                await self.async_request_refresh()
                after = tuple(self._watermarks.get(k) for k in ("consumption", "cost"))
                target = (datetime.now(_DK_TZ).date()-timedelta(days=1)).isoformat()
                pause = _IMPORT_PAUSE if before != after and after != (target, target) else _IDLE_PAUSE
                _LOGGER.info("Import status: consumption=%s cost=%s; next check in %s seconds", *after, pause)
                await asyncio.sleep(pause)
            except asyncio.CancelledError:
                raise
            except Exception as err:
                _LOGGER.warning("Eloverblik background update failed: %s", err)
                if isinstance(err, aiohttp.ClientResponseError) and err.status in (429, 503):
                    delay = max(delay, 60)
                    try:
                        delay = max(delay, int(err.headers.get("Retry-After", 0)))
                    except (ValueError, TypeError, AttributeError):
                        pass
                if isinstance(err, aiohttp.ClientResponseError) and err.status == 401:
                    self._access_token = None
                if isinstance(err, (asyncio.TimeoutError, aiohttp.ClientResponseError)):
                    self._chunk_days = max(30, self._chunk_days // 2)
                _LOGGER.info("Retrying in %s seconds; chunk size %s days", delay, self._chunk_days)
                await asyncio.sleep(delay)
                delay = min(delay * 2, 21600)

    async def _reconcile(self, stat_id, name, unit, replacements):
        """Rewrite recent existing rows and their cumulative sums as one batch."""
        if not replacements:
            return
        recorder = get_instance(self.hass)
        stats = await recorder.async_add_executor_job(
            lambda: get_last_statistics(self.hass, 200, stat_id, True, {"sum", "state"})
        )
        existing = {}
        for row in stats.get(stat_id, []):
            raw = row["start"]
            stamp = (datetime.fromtimestamp(raw, _UTC) if isinstance(raw, (int, float))
                     else raw.astimezone(_UTC) if isinstance(raw, datetime)
                     else datetime.fromisoformat(raw).astimezone(_UTC))
            if row.get("state") is None or row.get("sum") is None:
                raise RuntimeError("Cannot reconcile statistics without state and sum")
            existing[stamp] = row
        if not existing:
            return
        first, last = min(existing), max(existing)
        candidates = {h: round(v, 4) for h, v in replacements.items() if first < h <= last}
        changed = [h for h, v in candidates.items() if h not in existing or abs(v-existing[h]["state"]) > 0.00005]
        if not changed:
            return
        start = min(changed)
        anchor = max(h for h in existing if h < start)
        running = existing[anchor]["sum"]
        rows = []
        for h in sorted(set(existing) | set(candidates)):
            if h < start:
                continue
            value = candidates[h] if h in candidates else existing[h]["state"]
            running = round(running + value, 4)
            rows.append(StatisticData(start=h, state=value, sum=running))
        async_add_external_statistics(self.hass, self._make_metadata(stat_id, name, unit), rows)
        _LOGGER.info("Reconciliation queued for %s: %d changed hours, %d rewritten rows", stat_id, len(changed), len(rows))

    async def _revalidate_recent(self, today, area):
        now = datetime.now(_UTC).timestamp()
        if now < self._cache.get("v3_recheck_at", 0):
            return
        start = today - timedelta(days=7)
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90)) as session:
            token = await self._get_access_token(session)
            headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
            pts = dict(await self._fetch_consumption_chunk(session, headers, start.isoformat(), today.isoformat()))
        values, costs = {}, {}
        charges = self._cache.get("charges")
        pending = self._cache.setdefault("consumption", {})
        markup = float(self.config.get("fortjeneste") or 0)
        vat = 1 + float(self.config.get("vat_percent", 25))/100
        for i in range(7):
            day = start + timedelta(days=i)
            hours = self._hours(day)
            if not all(h in pts for h in hours):
                _LOGGER.info("Recent day %s incomplete; will retry", day)
                continue
            daily = {h: pts[h] for h in hours}
            values.update(daily)
            pending[day.isoformat()] = {h.isoformat(): v for h,v in daily.items()}
            self._update_recent_hourly(list(daily.items()))
            if charges:
                try:
                    slots = await self._prices(day, area)
                    grid = self._parse_charges_for_date(charges, day)
                    for h,v in daily.items():
                        spot = sum(slots[(h+timedelta(minutes=m)).isoformat()] for m in (0,15,30,45))/4
                        costs[h] = v*(spot+markup+grid[h.astimezone(_DK_TZ).hour])*vat
                except Exception as err:
                    _LOGGER.warning("Recent cost reconciliation waiting for %s: %s", day, err)
        suffix = self.config["metering_point_id"][-4:]
        await self._reconcile(self.stat_id_consumption, f"Eloverblik consumption (…{suffix})", "kWh", values)
        await self._reconcile(self.stat_id_cost, f"Eloverblik total cost (…{suffix})", "DKK", costs)
        self._cache["recent"] = self._recent_hourly_consumption
        self._cache["v3_recheck_at"] = now + 3600
        await self._save_watermarks()

    async def _network_cycle(self):
        now = datetime.now(_DK_TZ)
        today = now.date()
        yesterday = today - timedelta(days=1)
        area = self._nordpool_area()
        for day in (today, today+timedelta(days=1)):
            if day > today and now.hour < 13:
                continue
            try:
                await self._prices(day, area)
            except Exception as err:
                _LOGGER.debug("Price update for %s: %s", day, err)
        prices = self._cache.setdefault("prices", {})
        for key in list(prices):
            if key < (today-timedelta(days=_NORDPOOL_HISTORY_DAYS)).isoformat():
                del prices[key]
        cons_sum, cons_last = await self._get_last_stat(self.stat_id_consumption)
        cost_sum, cost_last = await self._get_last_stat(self.stat_id_cost)
        def next_day(last, horizon):
            if last is None:
                return today-timedelta(days=horizon)
            day = last.astimezone(_DK_TZ).date()
            return day+timedelta(days=1) if last == self._hours(day)[-1] else day
        if cons_last is None:
            # Backwards probe will set the real start; temporary far date
            cursor = today - timedelta(days=_MAX_BACKFILL_DAYS)
        else:
            cursor = next_day(cons_last, _MAX_BACKFILL_DAYS)

        cost_cursor = max(next_day(cost_last, _NORDPOOL_HISTORY_DAYS), today-timedelta(days=_NORDPOOL_HISTORY_DAYS))
        self._watermarks["consumption"] = cons_last.astimezone(_DK_TZ).date().isoformat() if cons_last else None
        self._watermarks["cost"] = cost_last.astimezone(_DK_TZ).date().isoformat() if cost_last else None
        pending = self._cache.setdefault("consumption", {})
        for key in list(pending):
            if key < (today-timedelta(days=_NORDPOOL_HISTORY_DAYS)).isoformat():
                del pending[key]
        due = self._cache.get("charges_date") != today.isoformat()
        missing_cost = cursor >= today and cost_cursor < today and any((cost_cursor+timedelta(days=i)).isoformat() not in pending for i in range((today-cost_cursor).days))
        retry_at = self._cache.get("consumption_retry", 0)
        fetch_due = now.timestamp() >= retry_at
        if due or (fetch_due and (cursor < today or missing_cost)):
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=90)) as session:
                token = await self._get_access_token(session)
                headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
                if due:
                    async with session.post(f"{ELOVERBLIK_BASE}/meteringpoints/meteringpoint/getcharges", headers=headers, json={"meteringPoints":{"meteringPoint":[self.config["metering_point_id"]]}}) as resp:
                        resp.raise_for_status()
                        charges = await resp.json()
                    if not isinstance(charges, dict) or not charges.get("result"):
                        raise RuntimeError("Empty tariff response")
                    self._cache["charges"] = charges
                    self._cache["charges_date"] = today.isoformat()
                    await self._save_watermarks()
                if fetch_due:
                    # Backwards probe when no history yet: walk back until no data
                    if cons_last is None:
                        earliest = yesterday
                        step = timedelta(days=90)
                        for _ in range(12):  # safety ~3 years
                            probe_end = earliest
                            probe_start = max(probe_end - step, today - timedelta(days=_MAX_BACKFILL_DAYS))
                            _LOGGER.info("Probing backwards %s to %s", probe_start, probe_end)
                            pts = await self._fetch_consumption_chunk(
                                session, headers, probe_start.isoformat(), probe_end.isoformat()
                            )
                            if not pts:
                                break
                            earliest = probe_start
                            if probe_start <= today - timedelta(days=_MAX_BACKFILL_DAYS):
                                break
                            await asyncio.sleep(_REQUEST_PAUSE)
                        cursor = earliest
                        _LOGGER.info("Backwards probe finished; earliest data date %s", cursor)

                    # Start at the oldest missing date; never probe and refetch.
                    start = min(cursor, cost_cursor) if missing_cost else cursor

                    # Limit work per cycle, preserving responsiveness and API quota.
                    for _ in range(4):
                        if start >= today:
                            break
                        end = min(start+timedelta(days=self._chunk_days), today)
                        _LOGGER.info("Fetching consumption %s to %s (exclusive)", start, end)
                        pts = dict(await self._fetch_consumption_chunk(session, headers, start.isoformat(), end.isoformat()))
                        day = start
                        blocked = False
                        while day < end:
                            hours = self._hours(day)
                            complete = all(h in pts and math.isfinite(pts[h]) for h in hours)
                            if not complete:
                                # Empty leading days are allowed only before the first recorded day.
                                if cons_last is None and not any(h in pts for h in hours) and day < yesterday:
                                    day += timedelta(days=1)
                                    continue
                                blocked = True
                                break
                            rows = [(h, pts[h]) for h in hours]
                            if day >= today-timedelta(days=_NORDPOOL_HISTORY_DAYS):
                                pending[day.isoformat()] = {h.isoformat(): v for h,v in rows}
                            if day >= cursor:
                                cons_sum, cons_last = await self._insert(self.stat_id_consumption, f"Eloverblik consumption (…{self.config['metering_point_id'][-4:]})", "kWh", rows, cons_sum, cons_last)
                                self._watermarks["consumption"] = day.isoformat()
                                self._update_recent_hourly(rows)
                                self._cache["recent"] = self._recent_hourly_consumption
                            day += timedelta(days=1)
                        await self._save_watermarks()
                        _LOGGER.info("Consumption chunk: %s hourly values, watermark %s", len(pts), self._watermarks.get("consumption"))
                        if blocked:
                            self._cache["consumption_retry"] = now.timestamp()+3600
                            break
                        start = end
                        await asyncio.sleep(_REQUEST_PAUSE)
                    await self._save_watermarks()
        charges = self._cache.get("charges")
        if charges:
            markup = float(self.config.get("fortjeneste") or 0)
            vat = 1+float(self.config.get("vat_percent",25))/100
            for _ in range(10):
                if cost_cursor >= today:
                    break
                key = cost_cursor.isoformat()
                values = pending.get(key)
                if not values:
                    break
                try:
                    slots = await self._prices(cost_cursor, area)
                except Exception as err:
                    _LOGGER.warning("Cost import waiting for prices on %s: %s", key, err)
                    break
                grid = self._parse_charges_for_date(charges, cost_cursor)
                rows = []
                for h in self._hours(cost_cursor):
                    spot = sum(slots[(h+timedelta(minutes=m)).isoformat()] for m in (0,15,30,45))/4
                    rows.append((h, values[h.isoformat()]*(spot+markup+grid[h.astimezone(_DK_TZ).hour])*vat))
                cost_sum, cost_last = await self._insert(self.stat_id_cost, f"Eloverblik total cost (…{self.config['metering_point_id'][-4:]})", "DKK", rows, cost_sum, cost_last)
                self._watermarks["cost"] = key
                await self._save_watermarks()
                _LOGGER.info("Cost imported for %s", key)
                cost_cursor += timedelta(days=1)
        await self._save_watermarks()
        if cons_last and cons_last.astimezone(_DK_TZ).date() >= today-timedelta(days=7):
            await self._revalidate_recent(today, area)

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
