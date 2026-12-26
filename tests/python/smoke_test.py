"""Live smoke test: official azure-servicebus SDK against servicebus-lite on localhost:5672.

Expects a broker listening on localhost:5672 with HTTP administration on
localhost:5300. With --port, runs only the queue roundtrip against the native
listener fresh queue "native-smoke" instead.
"""

import sys
import uuid
from datetime import timedelta

from azure.core.exceptions import ResourceNotFoundError
from azure.core.pipeline.transport import RequestsTransport
from azure.servicebus import (
    ServiceBusClient,
    ServiceBusMessage,
    ServiceBusMessageState,
    ServiceBusReceiveMode,
    ServiceBusSubQueue,
)
from azure.servicebus.exceptions import MessageNotFoundError, ServiceBusError
from azure.servicebus.management import (
    CorrelationRuleFilter,
    ServiceBusAdministrationClient,
    SqlRuleAction,
    SqlRuleFilter,
)


def connection_string(port: int, host: str = "localhost") -> str:
    return (
        f"Endpoint=sb://{host}:{port};SharedAccessKeyName=RootManageSharedAccessKey;"
        "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
    )


CONNECTION_STRING = connection_string(5672)
ADMIN_CONNECTION_STRING = connection_string(5300, "127.0.0.1")
QUEUE = "orders"
NATIVE_QUEUE = "native-smoke"
RECEIVE_WAIT_SECONDS = 10
EMPTY_CHECK_WAIT_SECONDS = 2


class HttpLoopbackAdminTransport(RequestsTransport):
    """Rewrites the admin client's hard-coded https URL to the local HTTP listener.

    azure-servicebus 7.15.0 sets use_tls from UseDevelopmentEmulator=true but its
    generated administration client still hard-codes https://{endpoint}. Using a
    custom azure-core transport exercises the official XML serializers against the
    documented plaintext emulator administration endpoint.
    """

    def send(self, request, **kwargs):
        if request.url.startswith("https://"):
            request.url = "http://" + request.url[len("https://") :]
        return super().send(request, **kwargs)


def receive_one(receiver, wait_seconds: int = RECEIVE_WAIT_SECONDS):
    messages = receiver.receive_messages(max_message_count=1, max_wait_time=wait_seconds)
    assert len(messages) == 1, f"expected one message, got {len(messages)}"
    return messages[0]


def assert_empty(receiver, queue: str) -> None:
    remaining = receiver.receive_messages(max_message_count=1, max_wait_time=EMPTY_CHECK_WAIT_SECONDS)
    assert remaining == [], f"queue {queue} not empty: {len(remaining)} message(s)"


def exercise_queue(client: ServiceBusClient, queue: str) -> None:
    body = f"smoke-{uuid.uuid4()}"
    with client.get_queue_sender(queue) as sender:
        sender.send_messages(ServiceBusMessage(body))

    with client.get_queue_receiver(
        queue, receive_mode=ServiceBusReceiveMode.PEEK_LOCK, max_wait_time=RECEIVE_WAIT_SECONDS
    ) as receiver:
        message = receive_one(receiver)
        actual = str(message)
        assert actual == body, f"body mismatch: {actual!r} != {body!r}"
        receiver.complete_message(message)
        assert_empty(receiver, queue)


def exercise_settlement(client: ServiceBusClient, queue: str) -> None:
    main_options = dict(
        receive_mode=ServiceBusReceiveMode.PEEK_LOCK,
        max_wait_time=RECEIVE_WAIT_SECONDS,
    )
    with client.get_queue_sender(queue) as sender, client.get_queue_receiver(
        queue, **main_options
    ) as receiver:
        # Abandon and redelivery: azure-servicebus exposes the raw 0-based AMQP header delivery-count.
        body = f"smoke-abandon-{uuid.uuid4()}"
        message_id = f"id-{uuid.uuid4()}"
        sender.send_messages(ServiceBusMessage(body, message_id=message_id))
        first = receive_one(receiver)
        assert str(first) == body
        assert first.message_id == message_id
        assert first.delivery_count == 0, f"first delivery count was {first.delivery_count}"
        receiver.abandon_message(first)

        redelivered = receive_one(receiver)
        assert str(redelivered) == body
        assert redelivered.message_id == message_id
        assert redelivered.delivery_count == first.delivery_count + 1, (
            f"redelivered delivery count was {redelivered.delivery_count}"
        )
        receiver.complete_message(redelivered)
        assert_empty(receiver, queue)

        # Dead-letter metadata round-trip.
        dlq_body = f"smoke-dlq-{uuid.uuid4()}"
        dlq_id = f"id-{uuid.uuid4()}"
        dlq_reason = "PythonSmoke"
        dlq_description = "dead-lettered by the Python compatibility smoke"
        sender.send_messages(ServiceBusMessage(dlq_body, message_id=dlq_id))
        to_dead_letter = receive_one(receiver)
        receiver.dead_letter_message(
            to_dead_letter, reason=dlq_reason, error_description=dlq_description
        )
        assert_empty(receiver, queue)

        with client.get_queue_receiver(
            queue, sub_queue=ServiceBusSubQueue.DEAD_LETTER, **main_options
        ) as dead_letters:
            dead = receive_one(dead_letters)
            assert str(dead) == dlq_body
            assert dead.message_id == dlq_id
            assert dead.dead_letter_reason == dlq_reason
            assert dead.dead_letter_error_description == dlq_description
            dead_letters.complete_message(dead)
            assert_empty(dead_letters, f"{queue}/$DeadLetterQueue")

        # Deferred retrieval by sequence number.
        defer_body = f"smoke-defer-{uuid.uuid4()}"
        defer_id = f"id-{uuid.uuid4()}"
        sender.send_messages(ServiceBusMessage(defer_body, message_id=defer_id))
        to_defer = receive_one(receiver)
        sequence_number = to_defer.sequence_number
        assert sequence_number is not None
        receiver.defer_message(to_defer)
        assert_empty(receiver, queue)

        deferred = receiver.receive_deferred_messages(
            sequence_number, timeout=RECEIVE_WAIT_SECONDS
        )
        assert len(deferred) == 1, f"expected one deferred message, got {len(deferred)}"
        resumed = deferred[0]
        assert str(resumed) == defer_body
        assert resumed.message_id == defer_id
        assert resumed.sequence_number == sequence_number
        assert resumed.state == ServiceBusMessageState.DEFERRED
        receiver.complete_message(resumed)

        try:
            receiver.receive_deferred_messages(sequence_number, timeout=RECEIVE_WAIT_SECONDS)
        except (MessageNotFoundError, ServiceBusError):
            pass
        else:
            raise AssertionError("completed deferred sequence number should be not found")
        assert_empty(receiver, queue)


def exercise_administration(admin: ServiceBusAdministrationClient) -> None:
    suffix = uuid.uuid4().hex[:12]
    queue_name = f"SmokeQueue-{suffix}"
    topic_name = f"SmokeTopic-{suffix}"
    first_subscription = "first"
    second_subscription = "second"
    queue_exists = False
    topic_exists = False

    try:
        namespace = admin.get_namespace_properties()
        assert namespace.name
        assert namespace.namespace_type == "Messaging"
        assert namespace.created_at_utc is not None
        assert namespace.modified_at_utc is not None

        created = admin.create_queue(
            queue_name, max_delivery_count=7, enable_batched_operations=False
        )
        queue_exists = True
        assert created.name == queue_name
        assert created.max_delivery_count == 7
        assert created.enable_batched_operations is False

        fetched = admin.get_queue(queue_name.lower())
        assert fetched.name == queue_name.lower()
        assert fetched.max_delivery_count == 7

        queue_pages = [list(page) for page in admin.list_queues(max_page_size=1).by_page()]
        assert queue_pages and all(len(page) <= 1 for page in queue_pages)
        listed_queues = [queue for page in queue_pages for queue in page]
        assert sum(queue.name == queue_name for queue in listed_queues) == 1

        fetched.max_delivery_count = 8
        admin.update_queue(fetched)
        assert admin.get_queue(queue_name).max_delivery_count == 8

        queue_runtime = admin.get_queue_runtime_properties(queue_name)
        assert queue_runtime.name == queue_name
        assert queue_runtime.total_message_count == 0
        assert queue_runtime.active_message_count == 0
        assert queue_runtime.dead_letter_message_count == 0
        assert queue_runtime.scheduled_message_count == 0
        assert queue_runtime.transfer_message_count == 0
        assert queue_runtime.transfer_dead_letter_message_count == 0
        assert queue_runtime.size_in_bytes is not None
        assert queue_runtime.created_at_utc is not None
        assert queue_runtime.updated_at_utc is not None
        assert queue_runtime.accessed_at_utc is not None

        topic = admin.create_topic(topic_name, default_message_time_to_live="PT2H")
        topic_exists = True
        assert topic.name == topic_name
        assert topic.default_message_time_to_live == timedelta(hours=2)
        topic.default_message_time_to_live = "PT1H"
        admin.update_topic(topic)
        assert admin.get_topic(topic_name).default_message_time_to_live == timedelta(hours=1)

        topic_pages = [list(page) for page in admin.list_topics(max_page_size=1).by_page()]
        assert topic_pages and all(len(page) <= 1 for page in topic_pages)
        listed_topics = [item for page in topic_pages for item in page]
        assert sum(item.name == topic_name for item in listed_topics) == 1

        subscription = admin.create_subscription(
            topic_name, first_subscription, max_delivery_count=4
        )
        assert subscription.name == first_subscription
        assert subscription.max_delivery_count == 4
        admin.create_subscription(topic_name, second_subscription)

        subscription.max_delivery_count = 6
        admin.update_subscription(topic_name, subscription)
        assert admin.get_subscription(topic_name, first_subscription).max_delivery_count == 6

        subscription_pages = [
            list(page) for page in admin.list_subscriptions(topic_name, max_page_size=1).by_page()
        ]
        assert subscription_pages and all(len(page) <= 1 for page in subscription_pages)
        listed_subscriptions = [item for page in subscription_pages for item in page]
        assert {item.name for item in listed_subscriptions} == {
            first_subscription,
            second_subscription,
        }

        subscription_runtime = admin.get_subscription_runtime_properties(
            topic_name, first_subscription
        )
        assert subscription_runtime.name == first_subscription
        assert subscription_runtime.total_message_count == 0
        assert subscription_runtime.active_message_count == 0
        assert subscription_runtime.dead_letter_message_count == 0
        assert subscription_runtime.transfer_message_count == 0
        assert subscription_runtime.transfer_dead_letter_message_count == 0
        assert subscription_runtime.created_at_utc is not None
        assert subscription_runtime.updated_at_utc is not None
        assert subscription_runtime.accessed_at_utc is not None

        topic_runtime = admin.get_topic_runtime_properties(topic_name)
        assert topic_runtime.name == topic_name
        assert topic_runtime.subscription_count == 2
        assert topic_runtime.scheduled_message_count == 0
        assert topic_runtime.size_in_bytes is not None
        assert topic_runtime.created_at_utc is not None
        assert topic_runtime.updated_at_utc is not None
        assert topic_runtime.accessed_at_utc is not None

        default_rule = admin.get_rule(topic_name, first_subscription, "$Default")
        assert default_rule.name == "$Default"
        assert isinstance(default_rule.filter, SqlRuleFilter)
        assert default_rule.filter.sql_expression == "1=1"
        admin.delete_rule(topic_name, first_subscription, "$Default")
        assert list(admin.list_rules(topic_name, first_subscription)) == []

        sql_rule = admin.create_rule(
            topic_name,
            first_subscription,
            "sql-rule",
            filter=SqlRuleFilter("region = 'west'"),
            action=SqlRuleAction("SET routed = 'yes'"),
        )
        assert sql_rule.name == "sql-rule"
        assert sql_rule.filter.sql_expression == "region = 'west'"
        assert sql_rule.action is not None
        assert sql_rule.action.sql_expression == "SET routed = 'yes'"

        correlation_properties = {"region": "west", "priority": 2, "flag": True}
        correlation_rule = admin.create_rule(
            topic_name,
            first_subscription,
            "corr-rule",
            filter=CorrelationRuleFilter(
                correlation_id="corr-1",
                label="notice",
                properties=correlation_properties,
            ),
        )
        assert correlation_rule.name == "corr-rule"
        assert correlation_rule.filter.correlation_id == "corr-1"
        assert correlation_rule.filter.label == "notice"
        assert dict(correlation_rule.filter.properties) == correlation_properties
        assert correlation_rule.action is None

        fetched_sql = admin.get_rule(topic_name, first_subscription, "sql-rule")
        assert fetched_sql.filter.sql_expression == "region = 'west'"
        assert fetched_sql.action is not None
        assert fetched_sql.action.sql_expression == "SET routed = 'yes'"
        fetched_correlation = admin.get_rule(topic_name, first_subscription, "corr-rule")
        assert fetched_correlation.filter.correlation_id == "corr-1"
        assert dict(fetched_correlation.filter.properties) == correlation_properties

        rule_pages = [
            list(page)
            for page in admin.list_rules(
                topic_name, first_subscription, max_page_size=1
            ).by_page()
        ]
        assert rule_pages and all(len(page) <= 1 for page in rule_pages)
        listed_rules = [item for page in rule_pages for item in page]
        assert {item.name for item in listed_rules} == {"sql-rule", "corr-rule"}

        fetched_sql.filter = SqlRuleFilter("region = 'east'")
        fetched_sql.action = SqlRuleAction("SET routed = 'no'")
        admin.update_rule(topic_name, first_subscription, fetched_sql)
        updated_sql = admin.get_rule(topic_name, first_subscription, "sql-rule")
        assert updated_sql.filter.sql_expression == "region = 'east'"
        assert updated_sql.action is not None
        assert updated_sql.action.sql_expression == "SET routed = 'no'"

        admin.delete_rule(topic_name, first_subscription, "sql-rule")
        try:
            admin.get_rule(topic_name, first_subscription, "sql-rule")
        except (ResourceNotFoundError, ServiceBusError):
            pass
        else:
            raise AssertionError("deleted rule should not be found")
        admin.delete_rule(topic_name, first_subscription, "corr-rule")

        admin.delete_queue(queue_name)
        queue_exists = False
    finally:
        if topic_exists:
            for rule in ("sql-rule", "corr-rule"):
                try:
                    admin.delete_rule(topic_name, first_subscription, rule)
                except Exception:
                    pass
            for subscription_name in (first_subscription, second_subscription):
                try:
                    admin.delete_subscription(topic_name, subscription_name)
                except Exception:
                    pass
            try:
                admin.delete_topic(topic_name)
            except Exception:
                pass
        if queue_exists:
            try:
                admin.delete_queue(queue_name)
            except Exception:
                pass

def main() -> int:
    args = sys.argv[1:]
    if args:
        if len(args) != 2 or args[0] != "--port":
            print("Usage: smoke_test.py [--port PORT]", file=sys.stderr)
            return 2
        try:
            port = int(args[1])
        except ValueError:
            port = 0
        if not 1 <= port <= 65535:
            print("Usage: smoke_test.py [--port PORT]", file=sys.stderr)
            return 2
        with ServiceBusClient.from_connection_string(
            connection_string(port), retry_total=2, retry_backoff_factor=0.2
        ) as client:
            exercise_queue(client, NATIVE_QUEUE)
        print("python smoke: OK")
        return 0

    admin = ServiceBusAdministrationClient.from_connection_string(
        ADMIN_CONNECTION_STRING, transport=HttpLoopbackAdminTransport()
    )
    message_queue = f"SmokeMsg-{uuid.uuid4().hex[:12]}"
    try:
        exercise_administration(admin)
        admin.create_queue(message_queue)

        with ServiceBusClient.from_connection_string(
            CONNECTION_STRING, retry_total=2, retry_backoff_factor=0.2
        ) as client:
            exercise_settlement(client, message_queue)

        admin.delete_queue(message_queue)
        try:
            with ServiceBusClient.from_connection_string(
                CONNECTION_STRING, retry_total=1
            ) as client:
                with client.get_queue_sender(message_queue.upper()) as sender:
                    sender.send_messages(ServiceBusMessage("missing"))
        except ServiceBusError:
            pass
        else:
            raise AssertionError("deleted queue should surface an SDK entity error")
        message_queue = ""
    finally:
        if message_queue:
            try:
                admin.delete_queue(message_queue)
            except Exception:
                pass
        admin.close()

    print("python smoke: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
