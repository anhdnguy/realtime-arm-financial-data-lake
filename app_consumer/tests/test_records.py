import json

import pytest

from records import parse_record

TRADE = {"T": "t", "S": "NVDA", "i": 7340, "x": "V", "p": 247.84, "s": 40,
         "c": ["@", "I"], "z": "C", "t": "2026-12-07T19:20:21.881035865Z"}
CORRECTION = {"T": "c", "S": "NVDA", "t": "2026-12-07T19:20:25Z",
              "oi": 7340, "op": 247.84, "os": 40, "ci": 7341, "cp": 247.80, "cs": 40}
CANCEL = {"T": "x", "S": "NVDA", "t": "2026-12-07T19:20:26Z", "i": 7340, "p": 247.84, "s": 40, "a": "C"}


@pytest.mark.parametrize("record", [TRADE, CORRECTION, CANCEL])
def test_good_record_comes_back_unchanged(record):
    assert parse_record(json.dumps(record)) == record


def test_whole_number_price_is_good():
    # Alpaca sends 98, not 98.0: 43,295 of the 3M trades checked on 2026-12-18.
    record = dict(TRADE, p=98)

    assert parse_record(json.dumps(record)) == record


@pytest.mark.parametrize("record, field", [
    (TRADE, "i"), (TRADE, "p"), (TRADE, "s"),
    (CORRECTION, "oi"), (CORRECTION, "ci"), (CORRECTION, "cp"), (CORRECTION, "cs"),
    (CANCEL, "i"),
])
@pytest.mark.parametrize("value", [None, "12"])
def test_missing_or_text_field_is_bad(record, field, value):
    with pytest.raises(ValueError, match=f"'{field}'"):
        parse_record(json.dumps(dict(record, **{field: value})))


@pytest.mark.parametrize("record, field", [
    (TRADE, "p"), (TRADE, "s"), (CORRECTION, "cp"), (CORRECTION, "cs"),
])
@pytest.mark.parametrize("value", [0, -1])
def test_price_and_size_must_be_above_zero(record, field, value):
    with pytest.raises(ValueError, match=f"'{field}'"):
        parse_record(json.dumps(dict(record, **{field: value})))


@pytest.mark.parametrize("raw", ["not json", "[1, 2]", '{"S": "NVDA"}', '{"T": "q", "S": "NVDA"}'])
def test_invalid_json_or_unknown_type_is_bad(raw):
    with pytest.raises(ValueError):
        parse_record(raw)
