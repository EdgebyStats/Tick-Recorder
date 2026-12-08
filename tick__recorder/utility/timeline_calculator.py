import time as _time
from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

ZONES = {
    "ny_close":    (ZoneInfo("America/New_York"), 17),   # 17:00 NY -> 22:00 / 21:00 UTC (Broker Open & Friday Close)
    "sydney_open": (ZoneInfo("Australia/Sydney"), 8),  # 08:00 SYD -> 21:00 / 22:00 UTC (Sydney Bank Open)
    "ftmo_dd":     (ZoneInfo("Europe/Prague"), 0),      # 24:00 PRG -> 23:00 / 22:00 UTC (FTMO Daily DD Reset)
}

def get_utc_anchors(ts_ns: int | None = None, zones: dict = ZONES) -> dict[str, int]:
    sec = (ts_ns if ts_ns is not None else _time.time_ns()) // 1_000_000_000
    # 24:00 UTC of the current UTC day == 00:00 UTC of the next day 
    # dt_utc = datetime.fromtimestamp(ts_ns / 1_000_000_000, tz=timezone.utc)
    dt_24_utc = (
        datetime.fromtimestamp(sec, tz=UTC)
        .replace(hour=0, minute=0, second=0, microsecond=0)
        +timedelta(days=1)
    )
    anchors: dict[str, int] = {}

    for name, (zone, target_hour) in zones.items():
        offset = dt_24_utc.astimezone(zone).utcoffset()
        if offset is None:
            raise ValueError(f"Timezone {zone!r} returned no UTC offset")

        offset_hours = int(offset.total_seconds() // 3600)
        anchors[name] = (target_hour - offset_hours) % 24

    return anchors

def get_utc_schedule(ts_ns: int | None = None) -> dict[str, time]:
    anchors = get_utc_anchors(ts_ns)
    ny_hr = anchors["ny_close"]
    syd_hr = anchors["sydney_open"]

    return {
        "BROKER_OPEN":    time(ny_hr, 0),               # Sun raw broker feed open (NY 17:00)
        "SYDNEY_OPEN":    time(syd_hr, 0),              # Sun Sydney interbank open (SYD 08:00)
        "SAFE_OPEN":      time(max(ny_hr, syd_hr), 0),  # Sun safe open (both feed + Sydney active)
        "WEEKEND_CLOSE":  time(ny_hr, 0),               # Fri close (always NY 17:00)
        "ROLLOVER_START": time((ny_hr - 1) % 24, 55),   # Mon-Thu daily swap/spread pause start
        "ROLLOVER_END":   time(ny_hr, 15),              # Mon-Thu daily swap/spread pause end
        "FTMO_DD_RESET":  time(anchors["ftmo_dd"], 0),  # Daily FTMO drawdown reset (Prague 00:00)
    }