# -*- coding: utf-8 -*-
import random
import time
import logging
import threading
from copy import copy

import pika
from pika import credentials

try:
    from gevent import monkey
    if monkey.is_module_patched("_thread"):
        from gevent.queue import JoinableQueue as Queue
        from gevent.queue import Empty
        from gevent.queue import Full
    else:
        from .compat import Empty
        from .compat import Full
        from .compat import Queue
except Exception:
    from .compat import Empty
    from .compat import Full
    from .compat import Queue

from .filters import FieldFilter
from .formatters import JSONFormatter
from .compat import ExceptionReporter

logger = logging.getLogger(__name__)

# Upper bound (seconds) on how long closing a channel/connection may block.
# The AMQP close handshake is run in a background thread and joined with this
# timeout so an unresponsive broker (or a stub/test broker) can never hang
# shutdown indefinitely.
CLOSE_HANDSHAKE_TIMEOUT = 5.0


class RabbitMQHandlerOneWay(logging.Handler):
    """
    Python/Django logging handler to ship logs to RabbitMQ.
    Inspired by: https://github.com/ziXiong/MQHandler
    """
    def __init__(self, level=logging.NOTSET, formatter=None,
        host='localhost', port=5672, connection_params=None,
        username=None, password=None,
        exchange='log', declare_exchange=False,
        remove_request=True,
        routing_key_format="{name}.{level}",
        routing_key_formatter=None,
        close_after_emit=False,
        fields=None, fields_under_root=True, message_headers=None,
        record_fields=None, exclude_record_fields=None,
        send_callback=None, send_fail_callback=None,
        dropped_record_callback=None,
        max_send_retries=5,
        get_timeout_seconds=10,
        retry_delay=1.0,
        max_retry_delay=30.0,
        max_queue_size=0,
        heartbeat=60,
        content_type='text/plain'):
        # Initialize the handler.
        #
        # :param level:                 Logs level.
        # :param formatter:             Use custom formatter for the logs.
        # :param host:                  RabbitMQ host. Default localhost
        # :param port:                  RabbitMQ Port. Default 5672
        # :param connection_params:     Allow extra params to connect with RabbitMQ.
        # :param message_headers:       A dictionary of headers to be published with the message. Optional.
        # :param username:              Username in case of authentication.
        # :param password:              Password for the username.
        # :param exchange:              Send logs using this exchange.
        # :param declare_exchange:      Whether or not to declare the exchange.
        # :param remove_request:        If true (default), remove request/exc info
        # :param routing_key_format:    Customize how messages will be routed to the queues.
        # :param routing_key_formatter: Override how messages will be routed to the queues.
        #                               Formatter is passed record object.
        # :param close_after_emit:      Close connection after emit the record?
        # :param fields:                Send these fields as part of all logs.
        # :param fields_under_root:     Merge the fields in the root object.
        # :record_fields                A set of attributes that should be preserved from the record object.
        # :exclude_record_fields        A set of attributes that should be ignored from the record object.
        # :send_callback:               A function taking one int (num_send) called on send. Optional.
        # :send_failure_callback:       A function taking one int (num_send) called on failure to send. Optional.
        # :max_send_retries:            How many times to retry a record that failed to send before
        #                               dropping it. Default 5.
        # :get_timeout_seconds:         How long (seconds) the message worker blocks waiting for a new
        #                               record. Default 10.
        # :retry_delay:                 Base delay (seconds) between send retries. The delay doubles on
        #                               each consecutive failure (with jitter), capped at max_retry_delay.
        #                               Default 1.0.
        # :max_retry_delay:             Maximum delay (seconds) between send retries. Default 30.0.
        # :max_queue_size:              Maximum number of records to buffer in memory while the broker is
        #                               unreachable. 0 (default) means unbounded. When the queue is full,
        #                               new records are dropped and dropped_record_callback is invoked.
        # :heartbeat:                   Lower bound for heartbeat timeout.
        # :content_type:                The format of the message sent to the queue.

        super(RabbitMQHandlerOneWay, self).__init__(level=level)

        # Important instances/properties.
        self.exchange = exchange
        self.connection = None
        self.channel = None
        self.exchange_declared = not declare_exchange
        self.remove_request = remove_request
        self.routing_key_format = routing_key_format
        self.close_after_emit = close_after_emit
        self.max_send_retries = max_send_retries
        self.get_timeout_seconds = get_timeout_seconds
        self.retry_delay = retry_delay
        self.max_retry_delay = max_retry_delay
        self.max_queue_size = max_queue_size

        # Connection parameters.
        # Allow extra params when connect to RabbitMQ.
        # @see: http://pika.readthedocs.io/en/0.10.0/modules/parameters.html#pika.connection.ConnectionParameters
        conn_params = connection_params if isinstance(connection_params, dict) else {}
        self.connection_params = conn_params.copy()
        self.connection_params.update(dict(host=host, port=port, heartbeat=heartbeat))
        self.connection_params.setdefault('blocked_connection_timeout', 150)

        if username and password:
            self.connection_params['credentials'] = credentials.PlainCredentials(username, password)

        # Extra params for message publication
        self.message_headers = message_headers
        self.content_type = content_type

        # Save routing-key formatter.
        self.routing_key_formatter = routing_key_formatter

        # Logging.
        self.formatter = formatter or JSONFormatter(
            include=record_fields,
            exclude=exclude_record_fields
        )
        self.fields = fields if isinstance(fields, dict) else {}
        self.fields_under_root = fields_under_root
        self.send_callback = send_callback
        self.send_fail_callback = send_fail_callback
        self.dropped_record_callback = dropped_record_callback

        if len(self.fields) > 0:
            self.addFilter(FieldFilter(self.fields, self.fields_under_root))

        # Connect.
        self.createLock()

        # message queue
        # maxsize=0 means unbounded; a positive max_queue_size bounds the
        # in-memory buffer so a broker outage can't OOM the process.
        self.queue = Queue(maxsize=self.max_queue_size)
        self.start_message_worker()

    def open_connection(self):
        """
        Connect to RabbitMQ.
        """
        # Set logger for pika.
        # See if something went wrong connecting to RabbitMQ.
        if not self.connection or self.connection.is_closed or not self.channel or self.channel.is_closed:
            handler = logging.StreamHandler()
            handler.setFormatter(self.formatter)
            rabbitmq_logger = logging.getLogger('pika')
            orig_propagate = rabbitmq_logger.propagate
            orig_level = rabbitmq_logger.level
            rabbitmq_logger.addHandler(handler)
            rabbitmq_logger.propagate = False
            rabbitmq_logger.setLevel(logging.WARNING)

            try:
                # Connect.
                if not self.connection or self.connection.is_closed:
                    self.connection = pika.BlockingConnection(pika.ConnectionParameters(**self.connection_params))

                if not self.channel or self.channel.is_closed:
                    self.channel = self.connection.channel()

                if self.exchange_declared is False:
                    self.channel.exchange_declare(exchange=self.exchange, exchange_type='topic', durable=True, auto_delete=False)
                    self.exchange_declared = True
            finally:
                # Manually remove logger to avoid shutdown message. Done in a
                # finally so a failed connection attempt can't leak handlers.
                rabbitmq_logger.removeHandler(handler)
                rabbitmq_logger.propagate = orig_propagate
                rabbitmq_logger.setLevel(orig_level)

    def _close_target(self, target):
        try:
            target.close()
        except Exception:
            pass

    def _close_channel_and_connection(self):
        for attr in ("channel", "connection"):
            target = getattr(self, attr, None)
            setattr(self, attr, None)
            if target is not None:
                closer = threading.Thread(
                    target=self._close_target, args=(target,)
                )
                closer.daemon = True
                closer.start()
                closer.join(CLOSE_HANDSHAKE_TIMEOUT)

    def close_connection(self):
        """
        Close active connection.
        """
        self.stopping.set()
        if threading.current_thread() != getattr(self, 'worker_thread', None):
            self.stopped.wait(CLOSE_HANDSHAKE_TIMEOUT)

        # Run the AMQP close handshake in a background thread so a broker that
        # never responds (e.g. a network partition or a stub/test broker whose
        # event loop isn't being pumped) cannot block shutdown forever. We wait
        # up to CLOSE_HANDSHAKE_TIMEOUT for it to complete.
        self._close_channel_and_connection()

    def start_message_worker(self):
        self.stopping = threading.Event()
        self.stopped = threading.Event()
        self.worker_thread = threading.Thread(target=self.message_worker)
        self.worker_thread.daemon = True
        self.worker_thread.start()

    def record_dropped(self):
        if self.dropped_record_callback:
            self.dropped_record_callback(1)

    def record_sent(self):
        if self.send_callback:
            self.send_callback(1)

    def record_send_failed(self):
        if self.send_fail_callback:
            self.send_fail_callback(1)

    def message_worker(self):
        record = None
        routing_key = None
        retry_record = False
        num_retries = 0
        set_task_done = False

        while not self.stopping.is_set():
            try:
                if retry_record and num_retries > self.max_send_retries:
                    # failed to send after max retries
                    retry_record = False
                    num_retries = 0
                    self.record_dropped()
                    try:
                        if record is not None:
                            self.handleError(record)
                    except Exception:
                        pass
                    record = None
                    routing_key = None

                set_task_done = False
                if not retry_record:
                    record = None
                    routing_key = None
                    try:
                        record, routing_key = self.queue.get(block=True, timeout=self.get_timeout_seconds)
                        set_task_done = True
                    except Empty:
                        continue

                try:
                    if not self.connection or self.connection.is_closed or not self.channel or self.channel.is_closed:
                        self.open_connection()

                    self.channel.basic_publish(
                        exchange=self.exchange,
                        routing_key=routing_key,
                        body=record,
                        properties=pika.BasicProperties(
                            delivery_mode=2,
                            headers=self.message_headers,
                            content_type=self.content_type
                        )
                    )
                    retry_record = False
                    num_retries = 0
                    self.record_sent()
                    record = None
                    routing_key = None
                except Exception:
                    self.record_send_failed()
                    raise
                finally:
                    # only if a record was retrieved from queue, set it to done.
                    if set_task_done:
                        set_task_done = False
                        try:
                            self.queue.task_done()
                        except Exception:
                            pass

            except Exception as e:
                self.channel, self.connection = None, None
                if record is not None:
                    if not retry_record:
                        num_retries = 0
                    retry_record = True
                    num_retries += 1
                    if num_retries == 1:
                        logger.warning(
                            "failed to send log record to RabbitMQ: %s", e
                        )
                    # Exponential backoff before retrying, with jitter.
                    # Interruptible via `stopping` so shutdown is not delayed.
                    backoff = min(
                        self.max_retry_delay,
                        self.retry_delay * (2 ** (num_retries - 1)),
                    )
                    backoff *= random.uniform(0.5, 1.5)
                    self.stopping.wait(backoff)

            if self.close_after_emit:
                self._close_channel_and_connection()

            if self.stopping.is_set():
                break

        if retry_record and record is not None:
            self.record_dropped()
            try:
                self.handleError(record)
            except Exception:
                pass
            record = None
            routing_key = None
            retry_record = False

        self.stopped.set()

    def emit(self, record):
        if not hasattr(self, 'queue') or self.stopped.is_set():
            return

        try:
            if self.routing_key_formatter:
                routing_key = self.routing_key_formatter(record)
            else:
                routing_key = self.routing_key_format.format(
                    name=record.name,
                    level=record.levelname
                )

            if self.remove_request and hasattr(record, 'request'):
                no_exc_record = copy(record)
                del no_exc_record.exc_info
                del no_exc_record.exc_text
                del no_exc_record.request

                if record.exc_info:
                    exc_info = record.exc_info
                else:
                    exc_info = (None, record.getMessage(), None)

                if ExceptionReporter:
                    reporter = ExceptionReporter(record.request, is_email=False, *exc_info)
                    no_exc_record.traceback = reporter.get_traceback_text()

                formatted = self.format(no_exc_record)
            else:
                formatted = self.format(record)

            try:
                self.queue.put_nowait((formatted, routing_key))
            except Full:
                # Broker is down (or slow) and we're buffering too much in
                # memory. Drop the newest record so we can't OOM the process.
                self.record_dropped()
        except Exception as e:
            logger.warning("failed to format log record for RabbitMQ: %s", e)
            self.record_dropped()
            self.handleError(record)

    def queue_depth(self):
        """
        How many log messages the handler is waiting to send.
        """
        if hasattr(self, 'queue'):
            return self.queue.qsize()

        return 0

    def close(self):
        """
        Free resources.
        """
        self.acquire()
        try:
            self.close_connection()

            if hasattr(self, 'queue'):
                while True:
                    try:
                        item = self.queue.get_nowait()
                    except (Empty, AttributeError):
                        break
                    try:
                        self.record_dropped()
                        if isinstance(item, tuple) and len(item) > 0:
                            rec = item[0]
                        else:
                            rec = item
                        self.handleError(rec)
                    except Exception:
                        pass
                    finally:
                        try:
                            self.queue.task_done()
                        except Exception:
                            pass
                del self.queue
        finally:
            self.release()
            super(RabbitMQHandlerOneWay, self).close()
