from datetime import UTC, datetime

from .timeline_calculator import get_utc_schedule


def market_off_reason(now_utc: datetime | None = None, use_safe_open: bool = True) -> str | None:
    """
    Returns 'WEEKEND' or 'DAILY_ROLLOVER' if forex spot ticks are expected to be paused (in UTC), or 
    None if the market is actively open.
    """ 

    dt = now_utc if now_utc is not None else datetime.now(UTC)
    if dt.tzinfo is None: 
        dt = dt.replace(tzinfo=UTC)
    
    ts_ns = int(dt.timestamp()) * 1_000_000_000
    sched = get_utc_schedule(ts_ns)

    wd = dt.weekday() 
    t = dt.time() 

    open_time = sched["SAGE_OPEN"] if use_safe_open else sched["BROKER_OPEN"]

    #1. Weekend check: Friday >= WEEKEND_CLOSE through Sunday < open_time 
    if wd == 5:     # All Saturday 
        return "WEEKEND"
    if wd == 4 and t >= sched["WEEKEND_CLOSE"]: 
        return "WEEKEND"
    if wd == 6 and t < open_time: 
        return "WEEKEND"

    # Daily Rollover / Maintenance window (Mon-Thu evenings)
    if wd in (0,1,2,3) and sched["ROLLOVER_START"] <= t <= sched["ROLLOVER_END"]: 
        return "DAILY_ROLLOVER"

    return None 

def is_market_off(now_utc: datetime | None = None, use_safe_open: bool = True) -> bool: 
    """Convenience boolean for both recorder health checks and trading layers."""
    return market_off_reason(now_utc, use_safe_open=use_safe_open) is not None 
