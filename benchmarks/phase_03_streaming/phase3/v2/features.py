"""Only independent work is transported between workers and the state owner."""
import json
from phase3.pipeline import prepare as process


def prepare(payload):
    from phase3.v2.index import precompute
    obj = json.loads(process(payload))
    obj["blocking"] = precompute(obj["row"])
    return json.dumps(obj).encode()
