"""Diaspora event-fabric logging handler for Academy agents.

Provides :class:`DiasporaLogConfig` — an Academy ``LogConfig`` that ships
every log record to a Diaspora/Kafka topic — and :class:`DiasporaHandler`,
the underlying ``logging.Handler``.

Quickstart (local execution)::

    from diaspora_logger import DiasporaLogConfig
    log_cfg = DiasporaLogConfig(kafka_topic)

Quickstart (Globus Compute / remote execution)::

    from diaspora_logger import DiasporaLogConfig
    # Call prefetch() on the LOCAL machine before launching agents.
    # It gets a Globus token for Diaspora using your local Globus auth so
    # the remote worker never needs to sign in.
    log_cfg = DiasporaLogConfig.prefetch(kafka_topic)

    # Pass log_cfg to the Academy Manager as normal.
    # IMPORTANT: this package must also be pip-installed on the remote
    # Globus Compute endpoint so dill can deserialise DiasporaLogConfig.
"""

from __future__ import annotations

import contextlib
import logging
from collections.abc import Callable
from typing import Any

from academy.logging.configs.base import LogConfig

DEFAULT_FORMAT = (
    "%(asctime)s.%(msecs)03d %(name)s:%(lineno)d "
    "%(process)d %(threadName)s [%(levelname)s] %(message)s"
)


def resolve_kafka_topic(topic_name: str, namespace: str) -> str:
    """Expand a short topic name to ``namespace.topic`` if not already qualified."""
    return topic_name if "." in topic_name else f"{namespace}.{topic_name}"


def get_ssl_cafile() -> str | None:
    """Return certifi's CA bundle path if available, else ``None``."""
    try:
        import certifi
        return certifi.where()
    except ImportError:
        return None


def _json_safe(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_json_safe(v) for v in value]
    return repr(value)


class DiasporaHandler(logging.Handler):
    """Logging handler that publishes records to a Diaspora Kafka topic."""

    def __init__(self, producer: Any, kafka_topic: str, send_timeout: int = 30) -> None:
        super().__init__()
        self.producer = producer
        self.kafka_topic = kafka_topic
        self.send_timeout = send_timeout

    def filter(self, record: logging.LogRecord) -> Any:
        # kafka-python logs its own connection lifecycle via `kafka.*` loggers,
        # and its network thread also signs in again, which globus-sdk logs.
        # If this handler is attached to the root logger, shipping those
        # records back through the same producer is a feedback loop, not a real
        # message to ship. This is a filter because emit() runs under the
        # handler's lock: the thread must not wait for that lock while send()
        # waits for the thread.
        if record.name.startswith("kafka") or "kafka-python-producer" in str(record.threadName):
            return False
        return super().filter(record)

    def emit(self, record: logging.LogRecord) -> None:
        try:
            formatted = self.format(record) if self.formatter is not None else None
            event = {k: _json_safe(v) for k, v in record.__dict__.items()}
            event["message"] = record.getMessage()
            if formatted is not None:
                event["formatted"] = formatted
            self.producer.send(self.kafka_topic, event)
        except Exception:  # noqa: BLE001
            self.handleError(record)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self.producer.flush(timeout=self.send_timeout)
        super().close()


class DiasporaLogConfig(LogConfig):
    """Academy ``LogConfig`` that ships logs to a Diaspora Kafka topic.

    The ``KafkaProducer`` is created inside :meth:`init_logging` so the
    config object stays pickleable and can be sent to remote workers.

    For **local execution** (threads/processes on the same machine)::

        log_cfg = DiasporaLogConfig(kafka_topic)

    For **Globus Compute** (or any remote executor without Globus tokens)::

        log_cfg = DiasporaLogConfig.prefetch(kafka_topic)

    ``prefetch`` gets a Globus token on the local machine using your cached
    Globus auth, embeds it in the config, and the remote worker signs in with
    it — no Globus auth needed on the worker side. The token lasts up to 48
    hours, and can do everything in Diaspora that you can.

    This package must be installed on the remote endpoint::

        pip install academy-diaspora-logger   # on the endpoint machine
    """

    def __init__(
        self,
        kafka_topic: str,
        logger_name: str = "academy",
        level: int = logging.DEBUG,
        send_timeout: int = 30,
        max_block_ms: int = 10000,
        _credentials: dict[str, str] | None = None,
    ) -> None:
        super().__init__()
        self.kafka_topic = kafka_topic
        self.logger_name = logger_name
        self.level = level
        self.send_timeout = send_timeout
        self.max_block_ms = max_block_ms
        self._credentials = _credentials

    @classmethod
    def prefetch(
        cls,
        kafka_topic: str,
        logger_name: str = "academy",
        level: int = logging.DEBUG,
        send_timeout: int = 30,
        max_block_ms: int = 10000,
    ) -> "DiasporaLogConfig":
        """Fetch a Globus token now and embed it in the config.

        Call this on the **local machine** before launching agents on Globus
        Compute.  It uses your locally cached Globus auth to get a new token
        for the Diaspora service.  The token travels with the pickled config
        to the remote worker, so ``init_logging()`` can connect to Kafka
        without a Globus sign-in on the remote side.

        Args:
            kafka_topic: Fully-qualified topic name (``namespace.topic``).
            logger_name: Root logger name to attach the handler to.
            level: Logging level for the handler.
            send_timeout: Seconds to wait when flushing the Kafka producer.
            max_block_ms: Max milliseconds to block on producer send.

        Returns:
            A ``DiasporaLogConfig`` with an embedded token ready to be sent
            to a remote Globus Compute worker.
        """
        from diaspora_auth import ensure_topic, get_client
        from diaspora_event_sdk import get_globus_app

        client = get_client()
        # The app signs a person in, and the client signs a program in.
        authorizer = client.authorizer or get_globus_app().get_authorizer(client.resource_server)
        # Have it get a new token, since the cached one may end soon.
        authorizer.handle_missing_authorization()
        credentials = {
            "token": authorizer.get_authorization_header().removeprefix("Bearer "),
        }
        kafka_topic = ensure_topic(kafka_topic, client=client)
        return cls(
            kafka_topic,
            logger_name=logger_name,
            level=level,
            send_timeout=send_timeout,
            max_block_ms=max_block_ms,
            _credentials=credentials,
        )

    def init_logging(self) -> Callable[[], None]:
        from diaspora_event_sdk import Client, KafkaProducer

        if self._credentials is not None:
            # Remote path: use the pre-fetched token so we never sign in with
            # Globus on the worker.
            import globus_sdk

            client = Client(authorizer=globus_sdk.AccessTokenAuthorizer(self._credentials["token"]))
        else:
            # Local path: use the Globus tokens on disk.
            from diaspora_auth import ensure_topic, get_client

            client = get_client()  # also serves as an auth pre-check
            self.kafka_topic = ensure_topic(self.kafka_topic, client=client)

        producer_kwargs: dict[str, Any] = {"max_block_ms": self.max_block_ms}
        ssl_cafile = get_ssl_cafile()
        if ssl_cafile:
            producer_kwargs["ssl_cafile"] = ssl_cafile
        producer = KafkaProducer(client=client, **producer_kwargs)

        handler = DiasporaHandler(producer, self.kafka_topic, self.send_timeout)
        handler.setLevel(self.level)
        handler.setFormatter(logging.Formatter(DEFAULT_FORMAT, datefmt="%Y-%m-%d %H:%M:%S"))

        target = logging.getLogger(self.logger_name)
        target.setLevel(logging.DEBUG)
        target.addHandler(handler)

        def uninitialize() -> None:
            target.removeHandler(handler)
            # Flush via the handler first, then close the producer.
            # Reversing this order causes __del__ to fire during GC with a
            # 1-second timeout (kafka-python hardcoded) and raise KafkaTimeoutError.
            with contextlib.suppress(Exception):
                handler.close()
            with contextlib.suppress(Exception):
                producer.close(timeout=self.send_timeout)
            # Ensure kafka-python's __del__ guard sees the producer as closed.
            with contextlib.suppress(Exception):
                producer._closed = True

        return uninitialize


__all__ = [
    "DEFAULT_FORMAT",
    "DiasporaHandler",
    "DiasporaLogConfig",
    "get_ssl_cafile",
    "resolve_kafka_topic",
]
