import math
from decimal import Decimal

import pytest

from atlas.infrastructure.db.canonical import (
    canonical_json,
    ensure_no_sensitive_keys,
    fingerprint,
    validate_json,
)
from atlas.infrastructure.db.errors import InvalidPayloadError


def test_key_order_and_whitespace_do_not_matter() -> None:
    a = {"b": 1, "a": {"y": [1, 2], "x": None}}
    b = {"a": {"x": None, "y": [1, 2]}, "b": 1}
    assert canonical_json(a) == canonical_json(b) == b'{"a":{"x":null,"y":[1,2]},"b":1}'
    assert fingerprint(a) == fingerprint(b)


def test_list_order_is_significant() -> None:
    assert fingerprint({"a": [1, 2]}) != fingerprint({"a": [2, 1]})


def test_non_ascii_kept_as_utf8() -> None:
    assert canonical_json({"n": "Zoë"}) == '{"n":"Zoë"}'.encode()


def test_fingerprint_is_sha256_hex() -> None:
    f = fingerprint({})
    assert len(f) == 64 and set(f) <= set("0123456789abcdef")


def test_bool_is_never_an_integer() -> None:
    assert canonical_json({"a": True}) == b'{"a":true}'
    assert fingerprint({"a": True}) != fingerprint({"a": 1})
    assert fingerprint({"a": False}) != fingerprint({"a": 0})
    assert fingerprint({"a": [True]}) != fingerprint({"a": [1]})


@pytest.mark.parametrize("bad", [1.5, 1.0, math.nan, math.inf, -math.inf, 0.0])
def test_floats_and_nan_rejected(bad: float) -> None:
    with pytest.raises(InvalidPayloadError):
        canonical_json({"amount": bad})
    with pytest.raises(InvalidPayloadError):
        canonical_json({"nested": {"deep": [bad]}})


@pytest.mark.parametrize(
    "bad",
    [Decimal("1"), (1, 2), {1, 2}, b"x", object(), "a\x00b", "\ud800", 2**53, -(2**53)],
)
def test_unsupported_values_rejected(bad: object) -> None:
    with pytest.raises(InvalidPayloadError):
        canonical_json({"v": bad})


def test_safe_integer_boundary_accepted() -> None:
    canonical_json({"v": 2**53 - 1, "w": -(2**53 - 1)})


def test_non_string_keys_and_non_dict_payload_rejected() -> None:
    with pytest.raises(InvalidPayloadError):
        canonical_json({1: "a"})  # type: ignore[dict-item]
    with pytest.raises(InvalidPayloadError):
        canonical_json([1])  # type: ignore[arg-type]


def test_excessive_nesting_rejected() -> None:
    value: object = 1
    for _ in range(40):
        value = {"a": value}
    with pytest.raises(InvalidPayloadError):
        validate_json(value)


@pytest.mark.parametrize(
    "key", ["password", "apiKey", "api_key", "Authorization", "card_number", "cvv", "access-token", "PAN"]
)
def test_sensitive_metadata_keys_rejected(key: str) -> None:
    with pytest.raises(InvalidPayloadError):
        ensure_no_sensitive_keys({"ctx": [{key: "x"}]})


def test_ordinary_metadata_keys_allowed() -> None:
    ensure_no_sensitive_keys({"reason": "x", "company": "y", "span": 1, "operation": "z"})
