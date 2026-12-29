import json
from hashlib import sha256


def encode(value):
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        default=str,
        allow_nan=False,
        separators=(",", ":"),
    )


def digest(value):
    return sha256(encode(value).encode()).hexdigest()
