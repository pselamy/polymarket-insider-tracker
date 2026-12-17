"""Tests for canonical PostgreSQL URL handling."""

from __future__ import annotations

import warnings

import pytest
from hypothesis import given
from hypothesis import strategies as st

from polymarket_insider_tracker.storage.database_url import (
    DatabaseUrlError,
    DatabaseUrlMigrationWarning,
    normalize_database_url,
    render_database_url_safe,
)


@pytest.mark.parametrize("driver", ["postgresql+psycopg", "postgresql", "postgresql+asyncpg"])
def test_normalizes_supported_driver_spellings(driver: str) -> None:
    # Arrange
    source = f"{driver}://user:pass@localhost:5432/tracker"
    expected = "postgresql+psycopg://user:pass@localhost:5432/tracker"

    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", DatabaseUrlMigrationWarning)
        result = normalize_database_url(source)

    # Assert
    assert result == expected


@pytest.mark.parametrize("driver", ["postgresql+psycopg", "postgresql", "postgresql+asyncpg"])
@pytest.mark.parametrize("part", ["count", "driver", "replacement", "secret"])
def test_driver_warning_contents(driver: str, part: str) -> None:
    # Arrange
    source = f"{driver}://user:pass@localhost:5432/tracker"

    # Act
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        normalize_database_url(source)
    messages = [str(w.message) for w in caught]
    checks = {
        "count": len(messages) == (0 if driver == "postgresql+psycopg" else 1),
        "driver": not messages or driver in messages[0],
        "replacement": not messages or "postgresql+psycopg" in messages[0],
        "secret": all("pass" not in message for message in messages),
    }

    # Assert
    assert checks[part]


@pytest.mark.parametrize("part", ["prefix", "application", "sslmode"])
def test_preserves_portable_query_and_encoded_credentials(part: str) -> None:
    # Arrange
    source = "postgresql://user:p%40ss@localhost:5432/tracker?application_name=insider-tracker&sslmode=require"

    # Act
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        result = normalize_database_url(source)
    checks = {
        "prefix": result.startswith("postgresql+psycopg://user:p%40ss@localhost:5432/tracker?"),
        "application": "application_name=insider-tracker" in result,
        "sslmode": "sslmode=require" in result,
    }

    # Assert
    assert checks[part]


@pytest.mark.parametrize(
    "query_key",
    ["prepared_statement_cache_size", "prepared_statement_name_func", "server_settings", "ssl"],
)
@pytest.mark.parametrize("part", ["key", "driver", "secret"])
def test_rejects_asyncpg_specific_query_options_without_leaking_secret(
    query_key: str, part: str
) -> None:
    # Arrange
    secret = "do-not-print-this"
    source = f"postgresql+asyncpg://user:{secret}@localhost/tracker?{query_key}=value"

    # Act
    with pytest.raises(DatabaseUrlError) as caught:
        normalize_database_url(source)
    message = str(caught.value)
    checks = {
        "key": query_key in message,
        "driver": "Psycopg" in message,
        "secret": secret not in message,
    }

    # Assert
    assert checks[part]


@pytest.mark.parametrize(
    "source",
    [
        "mysql://user:pass@localhost/tracker",
        "postgresql+psycopg://localhost",
        "postgresql+psycopg:///tracker",
        "postgresql+psycopg://localhost:99999/tracker",
        "not a URL",
        "notaurl",
    ],
)
def test_rejects_malformed_or_incomplete_urls(source: str) -> None:
    # Arrange
    expected = "DATABASE_URL"

    # Act / Assert
    with pytest.raises(DatabaseUrlError, match=expected):
        normalize_database_url(source)


@pytest.mark.parametrize("part", ["password", "query", "path", "mask", "user", "host"])
def test_safe_rendering_masks_credentials_and_path_under_central_policy(part: str) -> None:
    # Arrange
    secret = "never-render-this"
    query_secret = "never-render-this-query"
    source = (
        f"postgresql+psycopg://tracker:{secret}@localhost:5432/research?sslpassword={query_secret}"
    )

    # Act
    rendered = render_database_url_safe(source)
    checks = {
        "password": secret not in rendered,
        "query": query_secret not in rendered,
        "path": "research" not in rendered,
        "mask": "***" in rendered,
        "user": "tracker" in rendered,
        "host": "localhost:5432" in rendered,
    }

    # Assert
    assert checks[part]


@pytest.mark.parametrize("part", ["credential", "mask"])
def test_safe_rendering_fails_closed_on_unparseable_input(part: str) -> None:
    # Arrange
    source = "postgresql://user:pw@[::1"

    # Act
    rendered = render_database_url_safe(source)
    checks = {"credential": "user:pw" not in rendered, "mask": "***" in rendered}

    # Assert
    assert checks[part]


@given(port=st.integers(min_value=1, max_value=65535))
def test_normalization_is_idempotent_for_valid_ports(port: int) -> None:
    # Arrange
    source = f"postgresql+psycopg://user:p%40ss@localhost:{port}/db?sslmode=require"

    # Act
    normalized = normalize_database_url(source)
    repeated = normalize_database_url(normalized)

    # Assert
    assert repeated == normalized


@given(
    port=st.one_of(
        st.integers(max_value=0, min_value=-100000), st.integers(min_value=65536, max_value=100000)
    )
)
def test_out_of_range_ports_fail_closed(port: int) -> None:
    # Arrange
    source = f"postgresql+psycopg://user:secret@localhost:{port}/db"

    # Act / Assert
    with pytest.raises(DatabaseUrlError):
        normalize_database_url(source)


@given(secret=st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789", min_size=8, max_size=30))
def test_safe_rendering_never_exposes_generated_password(secret: str) -> None:
    # Arrange
    source = f"postgresql+psycopg://user:{secret}@localhost/db"

    # Act
    rendered = render_database_url_safe(source)

    # Assert
    assert secret not in rendered


@given(port=st.integers(min_value=1, max_value=65535))
def test_valid_ports_are_preserved(port: int) -> None:
    # Arrange
    source = f"postgresql+psycopg://user:pw@localhost:{port}/db"

    # Act
    result = normalize_database_url(source)

    # Assert
    assert result == source


@given(boundary=st.sampled_from([" ", "\n", "\t", '"', "<", ">", "\x00"]))
def test_raw_scanner_boundaries_are_rejected(boundary: str) -> None:
    # Arrange
    source = f"postgresql+psycopg://user:secret@localhost/db{boundary}tail"

    # Act / Assert
    with pytest.raises(DatabaseUrlError):
        normalize_database_url(source)
