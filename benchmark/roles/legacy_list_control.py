"""Original ArticleQueue with W1 Kafka envelope bytes and private journal."""
from collections import Counter
from uuid import uuid4

from streaming.queue import ArticleQueue
from redis_list_broker import Record


def checked_take(queue):
    raw = queue.take(timeout=5)
    if not isinstance(raw, str):
        raise ValueError('Missing delivery or wrong Redis decoding mode')
    return raw


def check_empty(queue):
    lengths = [queue.client.llen(k) for k in (queue.name, queue.processing, queue.dead)]
    if any(lengths) or queue.client.hlen(queue.attempts):
        raise ValueError('Unfinished legacy Redis deliveries')


def recovery_order(client, messages):
    """Observe redelivery with one in flight and two newer arrivals."""
    sample = [raw.decode('utf-8') for raw in messages[:3]]
    if len(set(sample)) != 3:
        raise ValueError('Expected three distinct W1 messages')
    name = 'role-p4-legacy-recovery-' + uuid4().hex
    queue = ArticleQueue(client, name)
    client.lpush(name, sample[0])
    if checked_take(queue) != sample[0]:
        raise ValueError('Wrong initial legacy delivery')
    for raw in sample[1:]:
        client.lpush(name, raw)
    recovered = ArticleQueue(client, name)
    recovered.recover()
    received = []
    for _ in sample:
        raw = checked_take(recovered)
        received.append(raw)
        recovered.ack(raw)
    check_empty(recovered)
    if Counter(received) != Counter(sample):
        raise ValueError('Lost or duplicated messages during recovery')
    return dict(expected_order=[0, 1, 2], observed_order=[sample.index(v) for v in received],
                strict_fifo_preserved=received == sample, all_messages_recovered=True)


def legacy_profile(client, messages, state, signature):
    name = 'role-p4-legacy-' + uuid4().hex
    queue = ArticleQueue(client, name)
    queue.recover()
    for payload in messages:
        client.lpush(name, payload.decode('utf-8'))
    for index, expected in enumerate(messages):
        raw = checked_take(queue)
        payload = raw.encode('utf-8')
        if payload != expected:
            raise ValueError(f'Legacy delivery differs at input {index}')
        if state.ingest([Record(name, index, payload)])['inserted'] != 1:
            raise ValueError('Legacy journal insert failed')
        queue.ack(raw)
    check_empty(queue)
    return dict(topic=name, batch_size=1, journal_commits=len(messages),
                signature=signature(state.db, name, messages),
                recovery=recovery_order(client, messages),
                scope='Original ArticleQueue take/ack/recover. Direct LPUSH of frozen envelopes '
                      'bypasses the old normalized producer. Journal ordinals are synthetic.')
