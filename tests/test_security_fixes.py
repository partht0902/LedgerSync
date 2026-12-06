"""
Security regression tests for LedgerSync v2.0.
Covers Airflow backfill date validation, Streamlit XSS escaping & auth gates,
and destructive DB sync safeguards.
"""

import pytest

from src.batch.backfill import validate_backfill_dates
from src.ui import app as ui_app
from src.worker.export_worker import compute_manifest_token
from scripts.download_pg import validate_https_url
from scripts.sync_to_main_db import sync_test_to_main


class TestBackfillDateValidation:
    def test_valid_date_range(self):
        start, end = validate_backfill_dates("2026-09-01", "2026-09-07")
        assert (start, end) == ("2026-09-01", "2026-09-07")

    def test_same_day_and_default_fallback(self):
        start, end = validate_backfill_dates(None, None, default_date="2026-09-05")
        assert (start, end) == ("2026-09-05", "2026-09-05")

    @pytest.mark.parametrize(
        "bad_date",
        [
            "2026-02-30",
            "2026-13-01",
            "2026-9-1",
            "09-01-2026",
            "not-a-date",
            12345,
        ],
    )
    def test_invalid_dates_rejected(self, bad_date):
        with pytest.raises(ValueError):
            validate_backfill_dates(bad_date, "2026-09-10")

    @pytest.mark.parametrize(
        "payload",
        [
            "2026-09-01; rm -rf /",
            "2026-09-01 && whoami",
            "2026-09-01 | cat /etc/passwd",
            "$(id)",
            "`id`",
            "2026-09-01\nid",
        ],
    )
    def test_shell_injection_payloads_rejected(self, payload):
        with pytest.raises(ValueError):
            validate_backfill_dates(payload, "2026-09-10")
        with pytest.raises(ValueError):
            validate_backfill_dates("2026-09-01", payload)

    def test_missing_parameters_rejected(self):
        with pytest.raises(ValueError):
            validate_backfill_dates(None, "2026-09-10")
        with pytest.raises(ValueError):
            validate_backfill_dates("2026-09-01", None)

    def test_inverted_date_range_rejected(self):
        with pytest.raises(ValueError, match="start_date"):
            validate_backfill_dates("2026-09-10", "2026-09-01")


class TestStreamlitSecurity:
    @pytest.mark.parametrize(
        "payload,forbidden",
        [
            ("<script>alert(1)</script>", "<script>"),
            ("<img src=x onerror=alert(1)>", "<img"),
            ('" onclick="alert(1)"', '"'),
            ("' onmouseover='alert(1)'", "&#x27;"),
        ],
    )
    def test_escape_html_neutralizes_xss_payloads(self, payload, forbidden):
        escaped = ui_app.escape_html(payload)
        if forbidden == "&#x27;":
            assert "&#x27;" in escaped
            assert "'" not in escaped
        else:
            assert forbidden not in escaped

    def test_escape_html_handles_none(self):
        assert ui_app.escape_html(None) == ""

    def test_write_authorization_requires_token_or_explicit_local_flag(self, monkeypatch):
        monkeypatch.setattr(ui_app, "UI_ADMIN_TOKEN", "s3cr3t-token")
        monkeypatch.setattr(ui_app, "ALLOW_LOCAL_UNAUTH_UI", False)
        assert ui_app.is_write_authorized("") is False
        assert ui_app.is_write_authorized("wrong") is False
        assert ui_app.is_write_authorized("s3cr3t-token") is True

        monkeypatch.setattr(ui_app, "UI_ADMIN_TOKEN", "")
        assert ui_app.is_write_authorized("") is False
        monkeypatch.setattr(ui_app, "ALLOW_LOCAL_UNAUTH_UI", True)
        assert ui_app.is_write_authorized("") is True


class TestDestructiveSyncSafeguards:
    def test_refuses_without_confirm_flag(self, monkeypatch):
        monkeypatch.setenv("ALLOW_DESTRUCTIVE_SYNC", "true")
        with pytest.raises(PermissionError, match="--confirm"):
            sync_test_to_main(confirm=False)

    def test_refuses_without_env_guard(self, monkeypatch):
        monkeypatch.delenv("ALLOW_DESTRUCTIVE_SYNC", raising=False)
        with pytest.raises(PermissionError, match="ALLOW_DESTRUCTIVE_SYNC"):
            sync_test_to_main(confirm=True)

    def test_refuses_without_database_urls(self, monkeypatch):
        monkeypatch.setenv("ALLOW_DESTRUCTIVE_SYNC", "true")
        monkeypatch.delenv("TEST_DATABASE_URL", raising=False)
        monkeypatch.delenv("DATABASE_URL", raising=False)
        with pytest.raises(ValueError, match="TEST_DATABASE_URL"):
            sync_test_to_main(confirm=True)


class TestExportAndDownloadHardening:
    def test_compute_manifest_token_deterministic_sha256_lengths(self):
        t8 = compute_manifest_token("outbox-123", length=8)
        t32 = compute_manifest_token("curated/reconciled/file.parquet", length=32)
        assert len(t8) == 8
        assert len(t32) == 32
        assert t8 == compute_manifest_token("outbox-123", length=8)
        assert t8 != compute_manifest_token("outbox-456", length=8)

    def test_validate_https_url_accepts_https_and_rejects_others(self):
        url = "https://get.enterprisedb.com/postgresql/postgresql-16.4-1-windows-x64-binaries.zip"
        assert validate_https_url(url) == url
        for bad in ("http://example.com/pg.zip", "file:///etc/passwd", "ftp://example.com/pg.zip", "not-a-url"):
            with pytest.raises(ValueError):
                validate_https_url(bad)
