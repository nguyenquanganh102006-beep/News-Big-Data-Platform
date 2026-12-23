"""P4 W2 control with at most 128 outstanding Redis sends and ordered receipts."""
from dataclasses import dataclass
from hashlib import sha256

from redis.exceptions import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError
from redis_list_broker import SEND
from redis_watermark import Producer


@dataclass(frozen=True)
class Receipt:
    sender: object
    offset: int

    def get(self, timeout):
        if self.offset >= self.sender.confirmed:
            self.sender.flush(timeout)
        if self.offset >= self.sender.confirmed:
            raise RuntimeError("Missing send acknowledgement")
        return self


class PipelineProducer(Producer):
    """Only for bulk. A timed stream would need a separate linger deadline."""
    def __init__(self, broker, logical, serializer):
        super().__init__(broker, logical, serializer)
        self.pending = []
        self.confirmed = 0
        self.failed = False

    def send(self, topic, value):
        if self.failed or topic != self.logical:
            raise ValueError("Inactive producer or unexpected topic")
        payload = self.serializer(value)
        if not isinstance(payload, bytes) or self.offset >= 2**53:
            raise ValueError("Expected raw bytes and exact offset")
        receipt = Receipt(self, self.offset)
        self.pending.append((self.offset, sha256(payload).hexdigest(), payload))
        self.payload_sha.update(payload + b"\n")
        self.offset += 1
        if len(self.pending) == 128:
            self.flush(30)
        return receipt

    def _execute(self):
        broker = self.broker
        with broker.client.pipeline(transaction=False) as pipe:
            for offset, fingerprint, value in self.pending:
                pipe.eval(SEND, 3, broker.end, broker.digests, broker.ready, offset, fingerprint, value)
            return pipe.execute()

    def flush(self, timeout):
        if self.failed or timeout <= 0:
            raise RuntimeError("Cannot confirm pipeline")
        if not self.pending:
            return
        self.failed = True
        retry = False
        try:
            confirmations = self._execute()
        except (RedisConnectionError, RedisTimeoutError):
            # The server may already have written any prefix of this same byte sequence.
            self.retries += 1
            retry = True
            confirmations = self._execute()
        if len(confirmations) != len(self.pending) or any(
                type(code) is not int or code not in (0, 1) for code in confirmations):
            raise ValueError("Missing or malformed Redis response")
        if (not retry and 0 in confirmations) or confirmations != sorted(confirmations):
            raise ValueError("Unexpected existing Redis offset")
        self.confirmed = self.offset
        self.pending.clear()
        self.failed = False
