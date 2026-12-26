"""Canonical JSON for idempotency fingerprints and stored metadata.

Rules (documented in docs/idempotency.md):
- Allowed: dict (str keys), list, str, int, bool, None.
- Rejected: float and NaN/Infinity (use strings or integer minor units), tuples, Decimal,
  datetime, bytes, any other type, NUL characters, lone surrogates, ints outside the
  IEEE-754 safe range, nesting deeper than MAX_DEPTH.
- bool is checked before int, so True is `true` and never `1`.
- Output: UTF-8, keys sorted, no whitespace, non-ASCII unescaped. List order is significant.
  Strings are NOT Unicode-normalised.
"""

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Any

from atlas.infrastructure.db.errors import InvalidPayloadError

MAX_DEPTH = 32
_SAFE_INT = 2**53 - 1

# Best-effort guard against secrets/payment data in event metadata (normalised key match).
_SENSITIVE_SUBSTRINGS = (
    "password",
    "passwd",
    "secret",
    "token",
    "authorization",
    "apikey",
    "privatekey",
    "cardnumber",
    "creditcard",
    "accountnumber",
    "iban",
)
_SENSITIVE_EXACT = frozenset({"pan", "cvv", "cvc", "cvv2", "ssn", "pin", "card"})


def validate_json(value: object, path: str = "$", depth: int = 0) -> None:
    if depth > MAX_DEPTH:
        raise InvalidPayloadError(f"{path}: nesting deeper than {MAX_DEPTH}")
    if value is None or isinstance(value, bool):
        return
    if isinstance(value, int):
        if abs(value) > _SAFE_INT:
            raise InvalidPayloadError(f"{path}: integer outside the safe range; use a string")
        return
    if isinstance(value, float):
        raise InvalidPayloadError(f"{path}: floating-point values are not allowed")
    if isinstance(value, str):
        if "\x00" in value:
            raise InvalidPayloadError(f"{path}: NUL character in string")
        try:
            value.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise InvalidPayloadError(f"{path}: string is not valid Unicode") from exc
        return
    if isinstance(value, list):
        for i, item in enumerate(value):
            validate_json(item, f"{path}[{i}]", depth + 1)
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise InvalidPayloadError(f"{path}: object keys must be strings")
            validate_json(key, f"{path}.<key>", depth + 1)
            validate_json(item, f"{path}.{key}", depth + 1)
        return
    raise InvalidPayloadError(f"{path}: unsupported type {type(value).__name__}")


def canonical_json(payload: Mapping[str, Any]) -> bytes:
    if not isinstance(payload, dict):
        raise InvalidPayloadError("payload must be a JSON object (dict)")
    validate_json(payload)
    return json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    ).encode("utf-8")


def fingerprint(payload: Mapping[str, Any]) -> str:
    return hashlib.sha256(canonical_json(payload)).hexdigest()


def ensure_no_sensitive_keys(value: object, path: str = "$") -> None:
    if isinstance(value, dict):
        for key, item in value.items():
            norm = re.sub(r"[^a-z0-9]", "", str(key).lower())
            if norm in _SENSITIVE_EXACT or any(s in norm for s in _SENSITIVE_SUBSTRINGS):
                raise InvalidPayloadError(f"{path}.{key}: key looks sensitive; not stored in events")
            ensure_no_sensitive_keys(item, f"{path}.{key}")
    elif isinstance(value, list):
        for i, item in enumerate(value):
            ensure_no_sensitive_keys(item, f"{path}[{i}]")
