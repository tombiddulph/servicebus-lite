// Live smoke test: official @azure/service-bus SDK against servicebus-lite on localhost:5672.
// Expects a broker listening on localhost:5672 with an "orders" queue.

const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { ServiceBusClient } = require("@azure/service-bus");

const CONNECTION_STRING =
  "Endpoint=sb://localhost:5672;SharedAccessKeyName=RootManageSharedAccessKey;" +
  "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
const QUEUE = "orders";
const RECEIVE_WAIT_MS = 10000;
const EMPTY_CHECK_WAIT_MS = 2000;
const OVERALL_TIMEOUT_MS = 60000;

async function main() {
  const watchdog = setTimeout(() => {
    console.error(`javascript smoke: timed out after ${OVERALL_TIMEOUT_MS} ms`);
    process.exit(1);
  }, OVERALL_TIMEOUT_MS);
  watchdog.unref();

  const body = `smoke-${randomUUID()}`;
  const client = new ServiceBusClient(CONNECTION_STRING, {
    retryOptions: { maxRetries: 2, retryDelayInMs: 200, maxRetryDelayInMs: 1000, timeoutInMs: 10000 },
  });
  let sender;
  let receiver;
  try {
    sender = client.createSender(QUEUE);
    await sender.sendMessages({ body });

    receiver = client.createReceiver(QUEUE, { receiveMode: "peekLock" });
    const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: RECEIVE_WAIT_MS });
    assert.ok(message, "expected 1 message, got none");
    assert.equal(message.body, body);
    await receiver.completeMessage(message);

    const remaining = await receiver.receiveMessages(1, { maxWaitTimeInMs: EMPTY_CHECK_WAIT_MS });
    assert.equal(remaining.length, 0, `queue not empty after complete: ${remaining.length} message(s)`);
  } finally {
    await receiver?.close();
    await sender?.close();
    await client.close();
    clearTimeout(watchdog);
  }

  console.log("javascript smoke: OK");
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
