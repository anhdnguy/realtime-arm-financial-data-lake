"""Decode one Kafka record and check the fields dedup and VWAP need.

The receiver already checked S (Kafka key) and t (mark). A bad record raises
ValueError; the caller sends it to the DLQ.
"""
import json

# T -> (fields that must be whole numbers, fields that must be numbers above 0)
RULES = {
    "t": (("i",), ("p", "s")),             # trade
    "c": (("oi", "ci"), ("cp", "cs")),     # correction: original id, then the corrected trade
    "x": (("i",), ()),                     # cancel/error: the id is enough to void a trade
}


def parse_record(raw):
    """Return the record as a dict, or raise ValueError saying what is wrong."""
    record = json.loads(raw)   # invalid JSON raises JSONDecodeError, a ValueError
    if not isinstance(record, dict) or record.get("T") not in RULES:
        raise ValueError("record is not a JSON object with 'T' = t, c or x")

    ids, amounts = RULES[record["T"]]
    for field in ids:
        value = record.get(field)
        if type(value) is not int:
            raise ValueError(f"'{field}' is missing or not a whole number: {value!r}")
    for field in amounts:
        value = record.get(field)
        # int too: Alpaca sends whole-dollar prices as 98, not 98.0.
        if type(value) not in (int, float) or value <= 0:
            raise ValueError(f"'{field}' is missing or not a number above 0: {value!r}")
    return record
