import pytest

from elt_lakehouse.config.env import env_int_override

NAME = "GENERATOR_TEST_SIZE"


def test_returns_default_when_unset(monkeypatch):
    monkeypatch.delenv(NAME, raising=False)
    assert env_int_override(NAME, 50_000) == 50_000


@pytest.mark.parametrize("raw", ["", "   "])
def test_empty_or_blank_means_not_set(monkeypatch, raw):
    monkeypatch.setenv(NAME, raw)
    assert env_int_override(NAME, 50_000) == 50_000


def test_valid_value_overrides_default(monkeypatch):
    monkeypatch.setenv(NAME, "500")
    assert env_int_override(NAME, 50000) == 500


def test_surrounding_whitespace_is_ignored(monkeypatch):
    monkeypatch.setenv(NAME, " 500 ")
    assert env_int_override(NAME, 50000) == 500


@pytest.mark.parametrize("raw", ["abc", "12.5"])
def test_non_integer_raises_clear_error(monkeypatch, raw):
    monkeypatch.setenv(NAME, raw)
    with pytest.raises(ValueError, match=NAME):
        env_int_override(NAME, 50000)


@pytest.mark.parametrize("raw", ["0", "-5"])
def test_non_positive_raises(monkeypatch, raw):
    monkeypatch.setenv(NAME, raw)
    with pytest.raises(ValueError, match="positive"):
        env_int_override(NAME, 50000)
