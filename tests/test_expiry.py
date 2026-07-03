# ============================================================
#  test_expiry.py
#  Tests for trading day and expiry date calculations.
#
#  These tests catch the kind of bugs that caused silent data
#  corruption (wrong DTE → wrong Greeks → wrong backtests).
#
#  Run: python -m pytest tests/test_expiry.py -v
# ============================================================

import pytest
from datetime import date
from dhan_pipeline.setup_folders import (
    get_trading_days, get_monthly_equity_expiry, NSE_HOLIDAYS
)


class TestTradingDays:
    """Verify trading day generation excludes weekends and holidays."""

    def test_no_weekends(self):
        """Trading days must not include Saturdays or Sundays."""
        for year in [2023, 2024, 2025]:
            days = get_trading_days(year)
            weekends = [d for d in days if d.weekday() >= 5]
            assert weekends == [], f"Weekends found in {year}: {weekends}"

    def test_no_holidays(self):
        """Trading days must not include known NSE holidays."""
        for year in [2023, 2024, 2025]:
            days = set(get_trading_days(year))
            holidays = NSE_HOLIDAYS.get(year, set())
            overlap = days & holidays
            assert overlap == set(), f"Holidays in trading days for {year}: {overlap}"

    def test_reasonable_day_count(self):
        """Each year should have roughly 245–255 trading days."""
        for year in [2023, 2024, 2025]:
            days = get_trading_days(year)
            assert 240 <= len(days) <= 260, (
                f"{year}: {len(days)} trading days (expected 240-260)"
            )

    def test_2026_holidays_verified(self):
        """2026 holidays should match official NSE circular (16 holidays)."""
        holidays_2026 = NSE_HOLIDAYS.get(2026, set())
        assert len(holidays_2026) == 16, (
            f"Expected 16 holidays for 2026, got {len(holidays_2026)}"
        )
        # Verify a few key dates from the official circular
        assert date(2026, 1, 15) in holidays_2026, "Missing: Jan 15 Municipal Election"
        assert date(2026, 3, 3) in holidays_2026, "Missing: Mar 3 Holi"
        assert date(2026, 4, 3) in holidays_2026, "Missing: Apr 3 Good Friday"
        assert date(2026, 9, 14) in holidays_2026, "Missing: Sep 14 Ganesh Chaturthi"
        assert date(2026, 11, 10) in holidays_2026, "Missing: Nov 10 Diwali"
        # Verify wrong dates from old code are NOT present
        assert date(2026, 2, 17) not in holidays_2026, "Feb 17 is a Sunday, not a holiday"
        assert date(2026, 8, 15) not in holidays_2026, "Aug 15 is a Saturday, not a holiday"
        assert date(2026, 3, 6) not in holidays_2026, "Mar 6 was wrong Holi date"

    def test_all_days_are_dates(self):
        """All trading days should be date objects, not datetimes."""
        days = get_trading_days(2024)
        for d in days:
            assert isinstance(d, date), f"Expected date, got {type(d)}: {d}"

    def test_days_are_sorted(self):
        """Trading days should be in chronological order."""
        days = get_trading_days(2024)
        assert days == sorted(days), "Trading days are not sorted"


class TestMonthlyExpiry:
    """Verify monthly equity expiry date calculations."""

    def test_known_2024_expiries_thursday(self):
        """
        Verify against known 2024 monthly expiry dates.
        2024 used last Thursday of month for equity expiry.
        """
        known = {
            1: date(2024, 1, 25),   # Last Thursday of Jan 2024
            2: date(2024, 2, 29),   # Last Thursday of Feb 2024 (leap year)
            3: date(2024, 3, 28),   # Last Thursday of Mar 2024
        }
        for month, expected in known.items():
            result = get_monthly_equity_expiry(2024, month)
            assert result == expected, (
                f"Month {month}/2024: got {result}, expected {expected}"
            )

    def test_expiry_not_on_weekend(self):
        """Expiry date should never fall on a weekend."""
        for year in [2023, 2024, 2025]:
            for month in range(1, 13):
                expiry = get_monthly_equity_expiry(year, month)
                assert expiry.weekday() < 5, (
                    f"Expiry {expiry} is on a weekend (day={expiry.weekday()})"
                )

    def test_expiry_not_on_holiday(self):
        """Expiry date should never fall on a known NSE holiday."""
        for year in [2023, 2024, 2025]:
            holidays = NSE_HOLIDAYS.get(year, set())
            for month in range(1, 13):
                expiry = get_monthly_equity_expiry(year, month)
                assert expiry not in holidays, (
                    f"Expiry {expiry} is on a holiday!"
                )

    def test_expiry_within_month(self):
        """Expiry should be in the last week of the month."""
        for year in [2023, 2024]:
            for month in range(1, 13):
                expiry = get_monthly_equity_expiry(year, month)
                assert expiry.month == month, (
                    f"Expiry {expiry} not in month {month}"
                )
                assert expiry.day >= 20, (
                    f"Expiry {expiry} too early in month (day={expiry.day})"
                )
