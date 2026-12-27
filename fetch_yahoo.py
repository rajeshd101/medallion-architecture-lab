"""Fetch daily Yahoo Finance snapshots for the Bronze notebook."""

import hashlib  # SHA-256, used to derive the stable content-based batch ID
import json  # JSON encoding of payloads and digest input
import math  # isfinite, to drop NaN/Inf values
from datetime import datetime, timezone  # UTC timestamp for fetched_at
from zoneinfo import ZoneInfo  # America/New_York timezone for market dates

MARKET_TZ = ZoneInfo("America/New_York")  # US stock market timezone
FIELDS = ("Open", "High", "Low", "Close", "Volume")  # Yahoo column names, in order


def number_or_null(value):
    """Coerce a raw Yahoo value to a finite float, or None if it is NaN/Inf."""
    value = float(value)
    return value if math.isfinite(value) else None


def fetch_pages(client, symbols, start, end):
    """Fetch one snapshot page per ticker; returns a list of page dicts."""
    client.config.debug.hide_exceptions = False  # let yfinance surface real errors
    pages = []  # one (symbol, records) tuple per ticker
    for symbol in symbols:
        # Ticker.history keeps each symbol's own session dates and error boundary.
        frame = client.Ticker(symbol).history(
            start=start.isoformat(), end=end.isoformat(), interval="1d",
            auto_adjust=False, actions=False, timeout=30,
        )
        records = []  # parsed bars for this ticker
        for stamp, values in zip(frame.index, frame.reindex(columns=FIELDS).itertuples(index=False, name=None)):
            # Convert the timestamp to a New York date.
            day = stamp.tz_convert(MARKET_TZ).date() if stamp.tzinfo else stamp.date()
            numbers = [number_or_null(value) for value in values]
            records.append(dict(zip(("date", *[name.lower() for name in FIELDS]),
                                    (day.isoformat(), *numbers))))
        if not records:
            raise RuntimeError(f"Yahoo returned no daily bars for {symbol}. Check the dates or try again later.")
        pages.append((symbol, records))

    # Identical snapshots get the same batch ID even when downloaded at different times.
    digest_input = ["yahoo", "1d", start.isoformat(), end.isoformat(), sorted(pages)]
    batch_id = hashlib.sha256(json.dumps(digest_input, sort_keys=True, allow_nan=False).encode()).hexdigest()
    fetched_at = datetime.now(timezone.utc).isoformat()
    return [
        dict(batch_id=batch_id, source="yahoo", symbol=symbol, bar_interval="1d",
             requested_from=start.isoformat(), requested_to_exclusive=end.isoformat(),
             fetched_at=fetched_at, payload=json.dumps(records, allow_nan=False))
        for symbol, records in pages
    ]
