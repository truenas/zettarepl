# -*- coding=utf-8 -*-
from collections import namedtuple
from datetime import datetime, timezone, tzinfo
import logging

logger = logging.getLogger(__name__)

__all__ = ["TzClockDateTime", "TzClock"]

TzClockDateTime = namedtuple("TzClockDateTime", ["datetime", "offset_aware_datetime", "utc_datetime",
                                                 "legit_step_back"])


class TzClock:
    def __init__(self, tz: tzinfo | None, utcnow: datetime) -> None:
        """A `None` time zone means the system time zone."""
        self.utcnow: datetime = utcnow
        self.set_timezone(tz)

    def set_timezone(self, tz: tzinfo | None) -> None:
        self.timezone: tzinfo | None = tz
        self.now: datetime = self._calculate_now(self.utcnow)
        self.now_naive: datetime = self.now.replace(tzinfo=None)

    def tick(self, utcnow: datetime) -> TzClockDateTime:
        now = self._calculate_now(utcnow)
        now_naive = now.replace(tzinfo=None)
        try:
            if now_naive < self.now_naive and not (utcnow < self.utcnow):
                return TzClockDateTime(
                    now_naive,
                    now,
                    utcnow,
                    (self.now_naive - now_naive) + (utcnow - self.utcnow),
                )

            return TzClockDateTime(now_naive, now, utcnow, None)
        finally:
            self.utcnow = utcnow
            self.now = now
            self.now_naive = now_naive

    def _calculate_now(self, utcnow: datetime) -> datetime:
        return utcnow.replace(tzinfo=timezone.utc).astimezone(self.timezone)
