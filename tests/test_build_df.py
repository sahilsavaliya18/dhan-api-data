# ============================================================
#  test_build_df.py
#  Tests for data pipeline functions (timestamp parsing,
#  DataFrame building, disk space checking).
#
#  Run: python -m pytest tests/test_build_df.py -v
# ============================================================

import pytest
import numpy as np
import pandas as pd
from dhan_pipeline.shared_utils import check_disk_space, MONTHS, MONTHS_REV, CAP_CATEGORIES
from dhan_pipeline.fetch_index import parse_timestamps


class TestParseTimestamps:
    """Verify timestamp conversion handles both epoch formats."""

    def test_millisecond_timestamps(self):
        """Should handle millisecond epoch timestamps (> 1e10)."""
        ts = [1700000000000, 1700000060000]  # 2 timestamps, 1 min apart
        result = parse_timestamps(ts)
        assert len(result) == 2
        # parse_timestamps returns IST (UTC+5:30) formatted strings
        # 1700000000 UTC = 2023-11-15 01:23:20 IST
        assert "2023-11" in result.iloc[0], f"Unexpected date: {result.iloc[0]}"

    def test_second_timestamps(self):
        """Should handle second epoch timestamps (< 1e10)."""
        ts = [1700000000, 1700000060]
        result = parse_timestamps(ts)
        assert len(result) == 2
        assert "2023-11" in result.iloc[0], f"Unexpected date: {result.iloc[0]}"

    def test_empty_list(self):
        """Empty input should return empty series."""
        result = parse_timestamps([])
        assert len(result) == 0

    def test_timezone_is_ist(self):
        """All timestamps should be converted to IST (Asia/Kolkata)."""
        # 1700000000 ms epoch = 2023-11-14 22:13:20 UTC = 2023-11-15 03:43:20 IST
        ts = [1700000000000]
        result = parse_timestamps(ts)
        # IST is UTC+5:30, so the date shifts to Nov 15
        assert "2023-11-15" in result.iloc[0], f"Expected IST date 2023-11-15, got {result.iloc[0]}"


class TestSharedConstants:
    """Verify shared constants are consistent."""

    def test_months_complete(self):
        """MONTHS dict should have all 12 months."""
        assert len(MONTHS) == 12
        for i in range(1, 13):
            assert i in MONTHS

    def test_months_rev_roundtrip(self):
        """MONTHS_REV should reverse MONTHS correctly."""
        for num, name in MONTHS.items():
            assert MONTHS_REV[name] == num

    def test_cap_categories_count(self):
        """Should have exactly 3 cap categories."""
        assert len(CAP_CATEGORIES) == 3
        assert "LARGE_CAP" in CAP_CATEGORIES
        assert "MID_CAP" in CAP_CATEGORIES
        assert "SMALL_CAP" in CAP_CATEGORIES


class TestDiskSpaceCheck:
    """Verify disk space check utility."""

    def test_current_directory_has_space(self):
        """Current directory should have some free space."""
        ok, free_gb = check_disk_space(".")
        assert free_gb > 0, "Could not determine free disk space"

    def test_low_threshold_passes(self):
        """Setting min_gb=0 should always pass."""
        ok, _ = check_disk_space(".", min_gb=0)
        assert ok is True

    def test_unrealistic_threshold_fails(self):
        """Setting min_gb=999999 should fail."""
        ok, _ = check_disk_space(".", min_gb=999999)
        assert ok is False

    def test_invalid_path_returns_ok(self):
        """Invalid path should return ok=True (graceful fallback)."""
        ok, _ = check_disk_space("/nonexistent/path/that/does/not/exist")
        assert ok is True  # Can't check → assume OK
