// Expects a broker listening on IPv4 loopback with AMQP on 5672 (including an
// "orders" queue) and HTTP administration on 5300. With --port, runs only the
// messaging roundtrip against the native listener fresh "native-smoke" queue.

const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { ServiceBusAdministrationClient, ServiceBusClient } = require("@azure/service-bus");

const args = process.argv.slice(2);
let nativePort = null;
if (args.length > 0) {
  if (args.length !== 2 || args[0] !== "--port" || !/^[0-9]+$/.test(args[1])) {
    console.error("Usage: node smoke.js [--port PORT]");
    process.exit(2);
  }
  nativePort = Number(args[1]);
  if (nativePort < 1 || nativePort > 65535) {
    console.error("Usage: node smoke.js [--port PORT]");
    process.exit(2);
  }
}
const MESSAGING_CONNECTION_STRING =
  `Endpoint=sb://127.0.0.1:${nativePort ?? 5672};SharedAccessKeyName=RootManageSharedAccessKey;` +
  "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
const ADMIN_CONNECTION_STRING =
  "Endpoint=sb://127.0.0.1:5300;SharedAccessKeyName=RootManageSharedAccessKey;" +
  "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
const QUEUE = nativePort === null ? "orders" : "native-smoke";
const RECEIVE_WAIT_MS = 10000;
const EMPTY_CHECK_WAIT_MS = 2000;
const OVERALL_TIMEOUT_MS = 60000;

function assertQueueProperties(queue, expected) {
  assert.equal(queue.name, expected.name);
  assert.equal(queue.maxDeliveryCount, expected.maxDeliveryCount);
  assert.equal(queue.enableBatchedOperations, expected.enableBatchedOperations);
  assert.equal(queue.enablePartitioning, expected.enablePartitioning);
  assert.equal(queue.requiresSession, false);
  assert.equal(queue.requiresDuplicateDetection, false);
  assert.equal(queue.deadLetteringOnMessageExpiration, false);
  assert.equal(queue.enableExpress, false);
  assert.equal(queue.status, "Active");
  for (const property of [
    "lockDuration",
    "defaultMessageTimeToLive",
    "duplicateDetectionHistoryTimeWindow",
  ]) {
    assert.equal(typeof queue[property], "string", `missing ${property}`);
    assert.ok(queue[property].length > 0, `empty ${property}`);
  }
  assert.equal(typeof queue.maxSizeInMegabytes, "number", "missing maxSizeInMegabytes");
  assert.ok(queue.maxSizeInMegabytes > 0, "invalid maxSizeInMegabytes");
}

async function exerciseAdministration() {
  const queueName = `SmokeQueue-${randomUUID()}`;
  const admin = new ServiceBusAdministrationClient(ADMIN_CONNECTION_STRING, {
    retryOptions: { maxRetries: 0 },
  });
  const expected = {
    name: queueName,
    maxDeliveryCount: 8,
    enableBatchedOperations: false,
    enablePartitioning: false,
  };
  let exists = false;
  try {
    const created = await admin.createQueue(queueName, {
      maxDeliveryCount: expected.maxDeliveryCount,
      enableBatchedOperations: expected.enableBatchedOperations,
    });
    exists = true;
    assertQueueProperties(created, expected);

    const fetched = await admin.getQueue(queueName.toLowerCase());
    assertQueueProperties(fetched, expected);

    const listed = [];
    for await (const page of admin.listQueues().byPage({ maxPageSize: 1 })) {
      assert.equal(page.length, 1);
      listed.push(page[0]);
    }
    assert.equal(
      listed.filter((listedQueue) => listedQueue.name === QUEUE).length,
      1,
      "orders queue missing from list",
    );
    const matching = listed.filter((listedQueue) => listedQueue.name === queueName);
    assert.equal(matching.length, 1, `expected queue once in list, got ${matching.length}`);
    assertQueueProperties(matching[0], expected);

    await assert.rejects(admin.createQueue(queueName), (error) => {
      assert.equal(error.code, "MessageEntityAlreadyExistsError");
      assert.equal(error.statusCode, 409);
      return true;
    });

    fetched.maxDeliveryCount = 7;
    const updated = await admin.updateQueue(fetched);
    const expectedUpdated = { ...expected, maxDeliveryCount: 7 };
    assertQueueProperties(updated, expectedUpdated);

    const readBack = await admin.getQueue(queueName);
    assertQueueProperties(readBack, expectedUpdated);

    await admin.deleteQueue(queueName);
    exists = false;
    await assert.rejects(admin.getQueue(queueName), (error) => {
      assert.equal(error.code, "MessageEntityNotFoundError");
      assert.equal(error.statusCode, 404);
      return true;
    });
  } finally {
    if (exists) {
      await admin.deleteQueue(queueName).catch(() => {});
    }
  }
}

async function exerciseMessaging() {
  const body = `smoke-${randomUUID()}`;
  const client = new ServiceBusClient(MESSAGING_CONNECTION_STRING, {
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
  }
}

async function main() {
  const watchdog = setTimeout(() => {
    console.error(`javascript smoke: timed out after ${OVERALL_TIMEOUT_MS} ms`);
    process.exit(1);
  }, OVERALL_TIMEOUT_MS);
  watchdog.unref();
  try {
    await exerciseMessaging();
    if (nativePort === null) {
      await exerciseAdministration();
    }
  } finally {
    clearTimeout(watchdog);
  }

  console.log("javascript smoke: OK");
}

main().catch((err) => {
  console.error(err);
  process.exitCode = 1;
});
