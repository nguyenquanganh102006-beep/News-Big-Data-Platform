"""Quix Streams 3.23.4 with a synchronous StreamingDataFrame sink."""


def run(topic, group, checkpoint, tuning, handle, ready):
    from quixstreams import Application, message_context

    class Session(Application):
        # This version subscribes from run(). Signal readiness only once the
        # broker actually assigns the replay partition, including empty topics.
        announced = False

        def _on_assign(self, consumer, topic_partitions):
            super()._on_assign(consumer, topic_partitions)
            if topic_partitions and not self.announced:
                self.announced = True
                ready()

    app = Session(
        broker_address="kafka:9092",
        consumer_group=group,
        consumer_extra_config={"session.timeout.ms": 10_000, "heartbeat.interval.ms": 3_000},
        auto_offset_reset="earliest",
        auto_create_topics=False,
        processing_guarantee="at-least-once",
        state_dir=checkpoint,
        use_changelog_topics=False,
        consumer_poll_timeout=float(tuning),
        commit_every=1,
        loglevel="WARNING",
    )
    stream = app.topic(topic, key_deserializer="bytes", value_deserializer="bytes")

    def apply(payload):
        # Quix disables Kafka auto-commit. It records this offset only when
        # the callback succeeds, then commits the checkpoint synchronously.
        handle(message_context().offset, payload)

    app.dataframe(stream).update(apply)
    app.run()
