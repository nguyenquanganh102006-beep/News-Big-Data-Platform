"""Hadoop Streaming mapper with an order-preserving, line-safe output key."""
import base64
import json
import os
import pickle
import sys

from scripts.phase2_features import features


def main():
    part = os.environ["mapreduce_task_partition"]
    for line in sys.stdin.buffer:
        idx, row = json.loads(line)
        payload = pickle.dumps(features(tuple(row)), protocol=5)
        print(f"{idx:012d}", os.getpid(), part, base64.b64encode(payload).decode("ascii"), sep="\t")


if __name__ == "__main__":
    main()
