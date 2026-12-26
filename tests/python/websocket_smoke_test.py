"""Live Python SDK AMQP-over-WebSocket roundtrip against the native broker.

Usage: python websocket_smoke_test.py HTTPS_PORT SERVER_CERT_PEM

Start the broker with SERVICEBUSLITE_AMQP_WEBSOCKETS_ENABLED=true, HTTPS
administration on 127.0.0.1, and a fresh native-smoke queue. The PEM must
trust the server certificate and its subject alternative name must include
127.0.0.1. The broker must accept only /$servicebus/websocket with AMQPWSB10.
"""

import sys
import uuid

from azure.servicebus import ServiceBusClient, ServiceBusMessage, TransportType


def main() -> int:
    if len(sys.argv) != 3:
        print("Usage: websocket_smoke_test.py HTTPS_PORT SERVER_CERT_PEM", file=sys.stderr)
        return 2
    try:
        port = int(sys.argv[1])
        if not 1 <= port <= 65535:
            raise ValueError("invalid port")
    except ValueError:
        print("HTTPS_PORT must be between 1 and 65535", file=sys.stderr)
        return 2

    # Do not set UseDevelopmentEmulator=true: the Python SDK disables TLS for
    # that setting. The custom endpoint supplies the nonstandard HTTPS port;
    # the SDK adds /$servicebus/websocket and requests AMQPWSB10 itself.
    connection = (
        "Endpoint=sb://127.0.0.1/;SharedAccessKeyName=RootManageSharedAccessKey;"
        "SharedAccessKey=SAS_KEY_VALUE;"
    )
    body = f"python-websocket-{uuid.uuid4()}"
    message_id = uuid.uuid4().hex
    with ServiceBusClient.from_connection_string(
        connection,
        transport_type=TransportType.AmqpOverWebsocket,
        custom_endpoint_address=f"sb://127.0.0.1:{port}",
        connection_verify=sys.argv[2],
        retry_total=0,
    ) as client:
        with client.get_queue_sender("native-smoke") as sender:
            sender.send_messages(ServiceBusMessage(body, message_id=message_id), timeout=10)
        with client.get_queue_receiver("native-smoke", max_wait_time=10) as receiver:
            messages = receiver.receive_messages(max_message_count=1, max_wait_time=10)
            assert len(messages) == 1, f"expected one message, got {len(messages)}"
            message = messages[0]
            assert str(message) == body, f"unexpected message body: {str(message)!r}"
            assert message.message_id == message_id, f"unexpected message id: {message.message_id!r}"
            receiver.complete_message(message)

    print("PASS Python SDK WebSocket TLS send/receive/complete")
    return 0


if __name__ == "__main__":
    sys.exit(main())
