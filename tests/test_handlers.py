import asyncio
import logging
import time

import pika
import pytest

from amqp_mock import create_amqp_mock

from python_logging_rabbitmq import RabbitMQHandler, RabbitMQHandlerOneWay


def make_record(msg="hello", level="INFO", levelno=20, name="myapp", **extra):
    data = {
        "name": name,
        "levelname": level,
        "levelno": levelno,
        "msg": msg,
        "args": None,
    }
    data.update(extra)
    return logging.makeLogRecord(data)


def make_warning_record(msg="warning"):
    return make_record(msg=msg, level="WARNING", levelno=30, name="myapp")


async def wait_for_messages(mock, exchange, count=1, timeout=5):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout

    while True:
        messages = await mock.client.get_exchange_messages(exchange)
        if len(messages) >= count:
            return messages
        if loop.time() >= deadline:
            raise AssertionError(
                "expected %d message(s) on %s, got %d"
                % (count, exchange, len(messages))
            )
        await asyncio.sleep(0.02)


async def wait_for_messages_in_storage(mock, exchange, count=1, timeout=5):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    storage = mock.amqp_server._storage

    while True:
        messages = await storage.get_messages_from_exchange(exchange)
        if len(messages) >= count:
            return messages
        if loop.time() >= deadline:
            raise AssertionError(
                "expected %d message(s) on %s, got %d"
                % (count, exchange, len(messages))
            )
        await asyncio.sleep(0.02)


async def close_handler(handler):
    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, handler.close)


def run(coro):
    return asyncio.run(coro)


def test_rabbitmq_handler_publishes_to_rabbitmq_mock():
    async def scenario():
        async with create_amqp_mock() as mock:
            sent = []
            handler = RabbitMQHandler(
                host="127.0.0.1",
                port=mock.amqp_server.port,
                exchange="test.logs",
                declare_exchange=True,
                content_type="application/json",
                message_headers={"x-test": "1"},
                send_callback=sent.append,
            )
            record = make_record("hello sync")
            try:
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(None, handler.emit, record)

                messages = await wait_for_messages_in_storage(mock, "test.logs")
                assert len(messages) == 1
                message = messages[0]
                assert message.routing_key == "myapp.INFO"
                assert message.value["msg"] == "hello sync"
                assert message.properties["content_type"] == "application/json"
                assert message.properties["headers"]["x-test"] in (b"1", "1")
                assert sent == [1]
            finally:
                await close_handler(handler)

    run(scenario())


def test_rabbitmq_handler_close_after_emit_publishes_and_closes():
    async def scenario():
        async with create_amqp_mock() as mock:
            handler = RabbitMQHandler(
                host="127.0.0.1",
                port=mock.amqp_server.port,
                exchange="test.close",
                declare_exchange=True,
                close_after_emit=True,
            )
            try:
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(None, handler.emit, make_record("one shot"))

                messages = await wait_for_messages(mock, "test.close")
                assert messages[0].value["msg"] == "one shot"
                assert handler.connection is None
                assert handler.channel is None
            finally:
                await close_handler(handler)

    run(scenario())


def test_rabbitmq_handler_oneway_publishes_to_rabbitmq_mock():
    async def scenario():
        async with create_amqp_mock() as mock:
            sent = []
            handler = RabbitMQHandlerOneWay(
                host="127.0.0.1",
                port=mock.amqp_server.port,
                exchange="test.oneway",
                get_timeout_seconds=0.05,
                content_type="application/json",
                send_callback=sent.append,
                routing_key_formatter=lambda record: "custom.%s" % record.name,
            )
            try:
                handler.emit(make_warning_record("hello oneway"))

                messages = await wait_for_messages(mock, "test.oneway")
                assert len(messages) == 1
                message = messages[0]
                assert message.routing_key == "custom.myapp"
                assert message.value["msg"] == "hello oneway"
                assert message.properties["content_type"] == "application/json"
                assert sent == [1]
            finally:
                await close_handler(handler)

    run(scenario())


def test_oneway_emit_after_close_is_ignored():
    dropped = []
    handler = RabbitMQHandlerOneWay(
        host="127.0.0.1",
        port=0,
        get_timeout_seconds=0.05,
        dropped_record_callback=dropped.append,
    )
    handler.close()

    assert handler.stopped.is_set()
    assert not hasattr(handler, "queue")

    handler.emit(make_record("after close"))

    assert not hasattr(handler, "queue")
    assert dropped == []


def test_oneway_close_drains_queued_and_inflight_records(monkeypatch):
    import threading

    connect_attempt = threading.Event()

    def raise_failure(self):
        connect_attempt.set()
        raise RuntimeError("broker unreachable")

    monkeypatch.setattr(RabbitMQHandlerOneWay, "open_connection", raise_failure)

    dropped = []
    handler = RabbitMQHandlerOneWay(
        host="127.0.0.1",
        port=0,
        get_timeout_seconds=0.05,
        max_send_retries=10,
        retry_delay=10.0,
        max_retry_delay=20.0,
        dropped_record_callback=dropped.append,
    )
    try:
        handler.emit(make_record("inflight"))
        assert connect_attempt.wait(5)

        handler.emit(make_record("queued 1"))
        handler.emit(make_record("queued 2"))

        handler.close()

        assert dropped == [1, 1, 1]
        assert not hasattr(handler, "queue")
    finally:
        if hasattr(handler, "queue"):
            handler.close()


def test_oneway_retries_then_drops_record(monkeypatch):
    import threading

    def raise_failure(self):
        raise RuntimeError("broker unreachable")

    monkeypatch.setattr(RabbitMQHandlerOneWay, "open_connection", raise_failure)

    dropped_event = threading.Event()
    failed = []
    sent = []
    dropped = []

    def on_drop(count):
        dropped.append(count)
        dropped_event.set()

    handler = RabbitMQHandlerOneWay(
        host="127.0.0.1",
        port=0,
        get_timeout_seconds=0.05,
        max_send_retries=1,
        retry_delay=0.0,
        max_retry_delay=0.0,
        send_callback=sent.append,
        send_fail_callback=failed.append,
        dropped_record_callback=on_drop,
    )
    try:
        handler.emit(make_record("will retry"))

        assert dropped_event.wait(5)
        assert dropped == [1]
        assert len(failed) >= 2
        assert sent == []
    finally:
        handler.close()


def test_heartbeat_and_blocked_connection_timeout_defaults():
    handler = RabbitMQHandler()
    assert handler.connection_params["heartbeat"] == 60
    assert handler.connection_params["blocked_connection_timeout"] == 150
    assert handler.content_type == "text/plain"

    oneway = RabbitMQHandlerOneWay(
        host="127.0.0.1",
        port=0,
        get_timeout_seconds=0.05,
    )
    try:
        assert oneway.connection_params["heartbeat"] == 60
        assert oneway.connection_params["blocked_connection_timeout"] == 150
        assert oneway.content_type == "text/plain"
    finally:
        oneway.close()


def test_heartbeat_and_content_type_can_be_overridden():
    handler = RabbitMQHandler(
        heartbeat=5,
        content_type="application/vnd.test+json",
        connection_params={"heartbeat": 99, "socket_timeout": 10},
    )
    assert handler.connection_params["heartbeat"] == 5
    assert handler.connection_params["blocked_connection_timeout"] == 150
    assert handler.connection_params["socket_timeout"] == 10
    assert handler.content_type == "application/vnd.test+json"

    oneway = RabbitMQHandlerOneWay(
        host="127.0.0.1",
        port=0,
        get_timeout_seconds=0.05,
        heartbeat=7,
        content_type="application/vnd.test+json",
    )
    try:
        assert oneway.connection_params["heartbeat"] == 7
        assert oneway.connection_params["blocked_connection_timeout"] == 150
        assert oneway.content_type == "application/vnd.test+json"
    finally:
        oneway.close()


def test_explicit_blocked_connection_timeout_is_preserved():
    params = {"blocked_connection_timeout": 300, "socket_timeout": 10}
    handler = RabbitMQHandler(connection_params=params)
    assert handler.connection_params["blocked_connection_timeout"] == 300
    assert handler.connection_params["heartbeat"] == 60
    assert handler.connection_params["socket_timeout"] == 10

    oneway = RabbitMQHandlerOneWay(
        host="127.0.0.1",
        port=0,
        get_timeout_seconds=0.05,
        connection_params=params,
    )
    try:
        assert oneway.connection_params["blocked_connection_timeout"] == 300
        assert oneway.connection_params["heartbeat"] == 60
        assert oneway.connection_params["socket_timeout"] == 10
    finally:
        oneway.close()


def test_pika_logger_state_restored_after_connection_failure(monkeypatch):
    def raise_failure(*args, **kwargs):
        raise RuntimeError("cannot connect")

    monkeypatch.setattr(pika, "BlockingConnection", raise_failure)

    pika_logger = logging.getLogger("pika")
    original_propagate = pika_logger.propagate
    original_level = pika_logger.level
    pika_logger.propagate = True
    pika_logger.setLevel(logging.DEBUG)

    handler = RabbitMQHandlerOneWay(
        host="127.0.0.1",
        port=0,
        get_timeout_seconds=0.05,
    )
    try:
        with pytest.raises(RuntimeError):
            handler.open_connection()

        assert pika_logger.propagate is True
        assert pika_logger.level == logging.DEBUG
    finally:
        handler.close()
        pika_logger.propagate = original_propagate
        pika_logger.setLevel(original_level)


def test_oneway_emit_formatting_error_preserves_connection():
    handler = RabbitMQHandlerOneWay(
        host="127.0.0.1",
        port=0,
        get_timeout_seconds=0.05,
    )
    channel = object()
    connection = object()
    handler.channel = channel
    handler.connection = connection
    try:
        handler.emit(object())
        assert handler.channel is channel
        assert handler.connection is connection
    finally:
        handler.close()


def test_remove_request_omits_request_from_published_payload(monkeypatch):
    monkeypatch.setattr(
        "python_logging_rabbitmq.handlers.ExceptionReporter", None
    )

    async def scenario():
        async with create_amqp_mock() as mock:
            handler = RabbitMQHandler(
                host="127.0.0.1",
                port=mock.amqp_server.port,
                exchange="test.request",
                declare_exchange=True,
                remove_request=True,
            )
            record = make_record("with request")
            record.request = {"secret": "do not send"}
            try:
                loop = asyncio.get_running_loop()
                await loop.run_in_executor(None, handler.emit, record)

                messages = await wait_for_messages(mock, "test.request")
                assert "request" not in messages[0].value
                assert messages[0].value["msg"] == "with request"
            finally:
                await close_handler(handler)

    run(scenario())
