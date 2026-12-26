import pytest

from atlas.core.config import ConfigurationError, load_settings, normalise_database_url


def test_missing_url_is_an_error() -> None:
    with pytest.raises(ConfigurationError):
        load_settings({})


def test_url_is_read_and_normalised() -> None:
    s = load_settings({"ATLAS_DATABASE_URL": "postgresql://u:p@h/db"})
    assert s.database_url == "postgresql+psycopg://u:p@h/db"


def test_psycopg_url_unchanged_and_other_dialects_rejected() -> None:
    url = "postgresql+psycopg://u:p@h/db"
    assert normalise_database_url(url) == url
    with pytest.raises(ConfigurationError):
        normalise_database_url("sqlite:///x.db")
