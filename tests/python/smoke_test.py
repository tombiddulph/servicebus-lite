"""Live smoke test: official azure-servicebus SDK against servicebus-lite on localhost:5672.

Expects a broker listening on localhost:5672 with a "orders" queue. With
--port, runs the queue roundtrip against the native listener fresh queue
"native-smoke" instead.
"""

import sys
import urllib.error
import urllib.request
import uuid

from azure.servicebus import ServiceBusClient, ServiceBusMessage, ServiceBusReceiveMode
from azure.servicebus.exceptions import ServiceBusError


def connection_string(port: int) -> str:
    return (
        f"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;"
        "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
    )


CONNECTION_STRING = connection_string(5672)
QUEUE = "orders"
NATIVE_QUEUE = "native-smoke"
RECEIVE_WAIT_SECONDS = 10
EMPTY_CHECK_WAIT_SECONDS = 2


def exercise_queue(client: ServiceBusClient, queue: str) -> None:
    body = f"smoke-{uuid.uuid4()}"
    with client.get_queue_sender(queue) as sender:
        sender.send_messages(ServiceBusMessage(body))

    with client.get_queue_receiver(queue, receive_mode=ServiceBusReceiveMode.PEEK_LOCK) as receiver:
        received = receiver.receive_messages(max_message_count=1, max_wait_time=RECEIVE_WAIT_SECONDS)
        assert len(received) == 1, f"expected 1 message from {queue}, got {len(received)}"
        message = received[0]
        actual = str(message)
        assert actual == body, f"body mismatch: {actual!r} != {body!r}"
        receiver.complete_message(message)

        remaining = receiver.receive_messages(max_message_count=1, max_wait_time=EMPTY_CHECK_WAIT_SECONDS)
        assert remaining == [], f"queue {queue} not empty after complete: {len(remaining)} message(s)"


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

    queue_name = f"Smoke-{uuid.uuid4().hex}"
    queue_url = f"http://127.0.0.1:5300/{queue_name}"
    queue_description = (
        b'<entry xmlns="http://www.w3.org/2005/Atom"><content>'
        b'<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>'
        b"</content></entry>"
    )
    with urllib.request.urlopen(urllib.request.Request(queue_url, data=queue_description, method="PUT")) as response:
        assert response.status == 200

    try:
        with ServiceBusClient.from_connection_string(
            CONNECTION_STRING, retry_total=2, retry_backoff_factor=0.2
        ) as client:
            exercise_queue(client, QUEUE)
            exercise_queue(client, queue_name.upper())

        with urllib.request.urlopen(urllib.request.Request(queue_url, method="DELETE")) as response:
            assert response.status == 204
        try:
            with ServiceBusClient.from_connection_string(CONNECTION_STRING, retry_total=1) as client:
                with client.get_queue_sender(queue_name.upper()) as sender:
                    sender.send_messages(ServiceBusMessage("missing"))
        except ServiceBusError:
            pass
        else:
            raise AssertionError("deleted queue should surface an SDK entity error")
    finally:
        try:
            urllib.request.urlopen(urllib.request.Request(queue_url, method="DELETE")).close()
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise

    print("python smoke: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
