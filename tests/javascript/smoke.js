// Expects a broker listening on IPv4 loopback with AMQP on 5672 and HTTP
// administration on 5300. With --port, runs only the messaging roundtrip
// against the native listener fresh "native-smoke" queue.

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
const NATIVE_QUEUE = "native-smoke";
const RECEIVE_WAIT_MS = 10000;
const EMPTY_CHECK_WAIT_MS = 2000;
const OVERALL_TIMEOUT_MS = 90000;

function assertDate(value, label) {
  assert.ok(value instanceof Date, `${label} is not a Date: ${value}`);
  assert.ok(!Number.isNaN(value.getTime()), `${label} is an invalid Date`);
}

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

function assertQueueRuntime(runtime, name) {
  assert.equal(runtime.name, name);
  assert.equal(runtime.totalMessageCount, 0);
  assert.equal(runtime.activeMessageCount, 0);
  assert.equal(runtime.deadLetterMessageCount, 0);
  assert.equal(runtime.scheduledMessageCount, 0);
  assert.equal(runtime.transferMessageCount, 0);
  assert.equal(runtime.transferDeadLetterMessageCount, 0);
  assert.equal(typeof runtime.sizeInBytes, "number");
  assertDate(runtime.createdAt, "queue createdAt");
  assertDate(runtime.modifiedAt, "queue modifiedAt");
  assertDate(runtime.accessedAt, "queue accessedAt");
}

function assertSubscriptionProperties(subscription, topicName, subscriptionName, expected) {
  assert.equal(subscription.subscriptionName, subscriptionName);
  assert.equal(subscription.topicName, topicName);
  assert.equal(subscription.maxDeliveryCount, expected.maxDeliveryCount);
  assert.equal(subscription.enableBatchedOperations, expected.enableBatchedOperations);
  assert.equal(subscription.requiresSession, false);
  assert.equal(subscription.deadLetteringOnMessageExpiration, false);
  assert.equal(subscription.deadLetteringOnFilterEvaluationExceptions, true);
  assert.equal(subscription.status, "Active");
  assert.equal(subscription.availabilityStatus, "Available");
  for (const property of [
    "lockDuration",
    "defaultMessageTimeToLive",
    "autoDeleteOnIdle",
  ]) {
    assert.equal(typeof subscription[property], "string", `missing ${property}`);
    assert.ok(subscription[property].length > 0, `empty ${property}`);
  }
}

async function collectPages(iterator) {
  const pages = [];
  for await (const page of iterator) {
    pages.push(page);
  }
  return pages;
}

async function exerciseAdministration(admin) {
  const suffix = randomUUID().slice(0, 12);
  const queueName = `SmokeAdminQueue-${suffix}`;
  const topicName = `SmokeAdminTopic-${suffix}`;
  const firstSubscription = "first";
  const secondSubscription = "second";
  let queueExists = false;
  let topicExists = false;

  try {
    const namespace = await admin.getNamespaceProperties();
    assert.ok(namespace.name, "namespace name is missing");
    assert.equal(typeof namespace.messagingSku, "string");
    assertDate(namespace.createdAt, "namespace createdAt");
    assertDate(namespace.modifiedAt, "namespace modifiedAt");

    const expected = {
      name: queueName,
      maxDeliveryCount: 7,
      enableBatchedOperations: false,
      enablePartitioning: false,
    };
    const created = await admin.createQueue(queueName, {
      maxDeliveryCount: expected.maxDeliveryCount,
      enableBatchedOperations: expected.enableBatchedOperations,
    });
    queueExists = true;
    assertQueueProperties(created, expected);

    const fetched = await admin.getQueue(queueName.toLowerCase());
    assertQueueProperties(fetched, expected);

    const queuePages = await collectPages(
      admin.listQueues().byPage({ maxPageSize: 1 }),
    );
    assert.ok(queuePages.length > 0, "queue list returned no pages");
    for (const page of queuePages) {
      assert.ok(page.length <= 1, `page exceeded maxPageSize: ${page.length}`);
    }
    const listedQueues = queuePages.flat();
    const matching = listedQueues.filter((listedQueue) => listedQueue.name === queueName);
    assert.equal(matching.length, 1, `expected queue once in list, got ${matching.length}`);
    assertQueueProperties(matching[0], expected);

    const queueRuntime = await admin.getQueueRuntimeProperties(queueName);
    assertQueueRuntime(queueRuntime, queueName);

    await assert.rejects(admin.createQueue(queueName), (error) => {
      assert.equal(error.code, "MessageEntityAlreadyExistsError");
      assert.equal(error.statusCode, 409);
      return true;
    });

    fetched.maxDeliveryCount = 8;
    const updated = await admin.updateQueue(fetched);
    const expectedUpdated = { ...expected, maxDeliveryCount: 8 };
    assertQueueProperties(updated, expectedUpdated);

    const readBack = await admin.getQueue(queueName);
    assertQueueProperties(readBack, expectedUpdated);

    const topic = await admin.createTopic(topicName, {
      defaultMessageTimeToLive: "PT2H",
    });
    topicExists = true;
    assert.equal(topic.name, topicName);
    assert.equal(topic.defaultMessageTimeToLive, "PT2H");
    assert.equal(topic.maxSizeInMegabytes, 1024);
    assert.equal(topic.enablePartitioning, false);
    assert.equal(topic.supportOrdering, false);
    assert.equal(topic.enableBatchedOperations, true);
    assert.equal(topic.requiresDuplicateDetection, false);
    assert.equal(topic.status, "Active");
    assert.equal(topic.enableExpress, false);

    topic.defaultMessageTimeToLive = "PT1H";
    const updatedTopic = await admin.updateTopic(topic);
    assert.equal(updatedTopic.defaultMessageTimeToLive, "PT1H");
    assert.equal((await admin.getTopic(topicName)).defaultMessageTimeToLive, "PT1H");

    const topicPages = await collectPages(
      admin.listTopics().byPage({ maxPageSize: 1 }),
    );
    assert.ok(topicPages.length > 0, "topic list returned no pages");
    for (const page of topicPages) {
      assert.ok(page.length <= 1, `topic page exceeded maxPageSize: ${page.length}`);
    }
    const listedTopics = topicPages.flat();
    assert.equal(
      listedTopics.filter((listedTopic) => listedTopic.name === topicName).length,
      1,
      "topic missing from list",
    );

    const first = await admin.createSubscription(topicName, firstSubscription, {
      maxDeliveryCount: 4,
      enableBatchedOperations: false,
    });
    assertSubscriptionProperties(first, topicName, firstSubscription, {
      maxDeliveryCount: 4,
      enableBatchedOperations: false,
    });
    await admin.createSubscription(topicName, secondSubscription);

    first.maxDeliveryCount = 6;
    const updatedSubscription = await admin.updateSubscription(first);
    assertSubscriptionProperties(updatedSubscription, topicName, firstSubscription, {
      maxDeliveryCount: 6,
      enableBatchedOperations: false,
    });
    assertSubscriptionProperties(
      await admin.getSubscription(topicName, firstSubscription),
      topicName,
      firstSubscription,
      { maxDeliveryCount: 6, enableBatchedOperations: false },
    );

    const subscriptionPages = await collectPages(
      admin.listSubscriptions(topicName).byPage({ maxPageSize: 1 }),
    );
    assert.ok(subscriptionPages.length > 0, "subscription list returned no pages");
    for (const page of subscriptionPages) {
      assert.ok(
        page.length <= 1,
        `subscription page exceeded maxPageSize: ${page.length}`,
      );
    }
    const listedSubscriptions = subscriptionPages.flat();
    assert.deepEqual(
      listedSubscriptions.map((item) => item.subscriptionName).sort(),
      [firstSubscription, secondSubscription].sort(),
    );

    const subscriptionRuntime = await admin.getSubscriptionRuntimeProperties(
      topicName,
      firstSubscription,
    );
    assert.equal(subscriptionRuntime.subscriptionName, firstSubscription);
    assert.equal(subscriptionRuntime.topicName, topicName);
    assert.equal(subscriptionRuntime.totalMessageCount, 0);
    assert.equal(subscriptionRuntime.activeMessageCount, 0);
    assert.equal(subscriptionRuntime.deadLetterMessageCount, 0);
    assert.equal(subscriptionRuntime.transferMessageCount, 0);
    assert.equal(subscriptionRuntime.transferDeadLetterMessageCount, 0);
    assertDate(subscriptionRuntime.createdAt, "subscription createdAt");
    assertDate(subscriptionRuntime.modifiedAt, "subscription modifiedAt");
    assertDate(subscriptionRuntime.accessedAt, "subscription accessedAt");

    const topicRuntime = await admin.getTopicRuntimeProperties(topicName);
    assert.equal(topicRuntime.name, topicName);
    assert.equal(topicRuntime.subscriptionCount, 2);
    assert.equal(topicRuntime.scheduledMessageCount, 0);
    assert.equal(typeof topicRuntime.sizeInBytes, "number");
    assertDate(topicRuntime.createdAt, "topic createdAt");
    assertDate(topicRuntime.modifiedAt, "topic modifiedAt");
    assertDate(topicRuntime.accessedAt, "topic accessedAt");

    const defaultRule = await admin.getRule(topicName, firstSubscription, "$Default");
    assert.equal(defaultRule.name, "$Default");
    assert.equal(defaultRule.filter.sqlExpression, "1=1");
    await admin.deleteRule(topicName, firstSubscription, "$Default");
    assert.deepEqual(await collectPages(admin.listRules(topicName, firstSubscription)), []);

    const sqlRule = await admin.createRule(
      topicName,
      firstSubscription,
      "sql-rule",
      { sqlExpression: "region = 'west'" },
      { sqlExpression: "SET routed = 'yes'" },
    );
    assert.equal(sqlRule.name, "sql-rule");
    assert.equal(sqlRule.filter.sqlExpression, "region = 'west'");
    assert.equal(sqlRule.action.sqlExpression, "SET routed = 'yes'");

    const correlationRule = await admin.createRule(
      topicName,
      firstSubscription,
      "corr-rule",
      {
        correlationId: "corr-1",
        subject: "notice",
        applicationProperties: { region: "west", priority: 2, flag: true },
      },
    );
    assert.equal(correlationRule.name, "corr-rule");
    assert.equal(correlationRule.filter.correlationId, "corr-1");
    assert.equal(correlationRule.filter.subject, "notice");
    assert.deepEqual(correlationRule.filter.applicationProperties, {
      region: "west",
      priority: 2,
      flag: true,
    });

    const fetchedSql = await admin.getRule(topicName, firstSubscription, "sql-rule");
    assert.equal(fetchedSql.filter.sqlExpression, "region = 'west'");
    assert.equal(fetchedSql.action.sqlExpression, "SET routed = 'yes'");
    const fetchedCorrelation = await admin.getRule(
      topicName,
      firstSubscription,
      "corr-rule",
    );
    assert.equal(fetchedCorrelation.filter.correlationId, "corr-1");
    assert.deepEqual(fetchedCorrelation.filter.applicationProperties, {
      region: "west",
      priority: 2,
      flag: true,
    });

    const rulePages = await collectPages(
      admin.listRules(topicName, firstSubscription).byPage({ maxPageSize: 1 }),
    );
    assert.ok(rulePages.length > 0, "rule list returned no pages");
    for (const page of rulePages) {
      assert.ok(page.length <= 1, `rule page exceeded maxPageSize: ${page.length}`);
    }
    assert.deepEqual(
      rulePages
        .flat()
        .map((rule) => rule.name)
        .sort(),
      ["corr-rule", "sql-rule"],
    );

    fetchedSql.filter = { sqlExpression: "region = 'east'" };
    fetchedSql.action = { sqlExpression: "SET routed = 'no'" };
    const updatedSql = await admin.updateRule(topicName, firstSubscription, fetchedSql);
    assert.equal(updatedSql.filter.sqlExpression, "region = 'east'");
    assert.equal(updatedSql.action.sqlExpression, "SET routed = 'no'");

    await admin.deleteRule(topicName, firstSubscription, "sql-rule");
    await assert.rejects(admin.getRule(topicName, firstSubscription, "sql-rule"), (error) => {
      assert.equal(error.code, "MessageEntityNotFoundError");
      assert.equal(error.statusCode, 404);
      return true;
    });
    await admin.deleteRule(topicName, firstSubscription, "corr-rule");

    await admin.deleteQueue(queueName);
    queueExists = false;
    await assert.rejects(admin.getQueue(queueName), (error) => {
      assert.equal(error.code, "MessageEntityNotFoundError");
      assert.equal(error.statusCode, 404);
      return true;
    });

    await admin.deleteTopic(topicName);
    topicExists = false;
  } finally {
    if (topicExists) {
      for (const rule of ["sql-rule", "corr-rule"]) {
        await admin.deleteRule(topicName, firstSubscription, rule).catch(() => {});
      }
      await admin.deleteSubscription(topicName, firstSubscription).catch(() => {});
      await admin.deleteSubscription(topicName, secondSubscription).catch(() => {});
      await admin.deleteTopic(topicName).catch(() => {});
    }
    if (queueExists) {
      await admin.deleteQueue(queueName).catch(() => {});
    }
  }
}

async function receiveOne(receiver, label) {
  const messages = await receiver.receiveMessages(1, { maxWaitTimeInMs: RECEIVE_WAIT_MS });
  assert.equal(messages.length, 1, `expected 1 message from ${label}, got ${messages.length}`);
  return messages[0];
}

async function assertEmpty(receiver, queue) {
  const remaining = await receiver.receiveMessages(1, {
    maxWaitTimeInMs: EMPTY_CHECK_WAIT_MS,
  });
  assert.equal(remaining.length, 0, `queue ${queue} not empty: ${remaining.length} message(s)`);
}

async function exerciseMessaging(client, queue) {
  const sender = client.createSender(queue);
  const receiver = client.createReceiver(queue, { receiveMode: "peekLock" });
  try {
    // Basic send, receive and complete.
    const body = `smoke-${randomUUID()}`;
    await sender.sendMessages({ body });
    const [message] = await receiver.receiveMessages(1, { maxWaitTimeInMs: RECEIVE_WAIT_MS });
    assert.ok(message, "expected 1 message, got none");
    assert.equal(message.body, body);
    await receiver.completeMessage(message);
    await assertEmpty(receiver, queue);

    // Abandon and redelivery: @azure/service-bus 7.10.0 exposes rhea's 0-based deliveryCount.
    const abandonBody = `smoke-abandon-${randomUUID()}`;
    const abandonId = `id-${randomUUID()}`;
    await sender.sendMessages({ body: abandonBody, messageId: abandonId });
    const first = await receiveOne(receiver, queue);
    assert.equal(first.body, abandonBody);
    assert.equal(first.messageId, abandonId);
    assert.equal(first.deliveryCount, 0);
    await receiver.abandonMessage(first);

    const redelivered = await receiveOne(receiver, queue);
    assert.equal(redelivered.body, abandonBody);
    assert.equal(redelivered.messageId, abandonId);
    assert.equal(redelivered.deliveryCount, first.deliveryCount + 1);
    await receiver.completeMessage(redelivered);
    await assertEmpty(receiver, queue);

    // Dead-letter metadata round-trip.
    const dlqBody = `smoke-dlq-${randomUUID()}`;
    const dlqId = `id-${randomUUID()}`;
    const dlqReason = "JavaScriptSmoke";
    const dlqDescription = "dead-lettered by the JavaScript compatibility smoke";
    await sender.sendMessages({ body: dlqBody, messageId: dlqId });
    const toDeadLetter = await receiveOne(receiver, queue);
    await receiver.deadLetterMessage(toDeadLetter, {
      deadLetterReason: dlqReason,
      deadLetterErrorDescription: dlqDescription,
    });
    await assertEmpty(receiver, queue);

    const deadLetters = client.createReceiver(queue, {
      receiveMode: "peekLock",
      subQueueType: "deadLetter",
    });
    try {
      const dead = await receiveOne(deadLetters, `${queue}/$DeadLetterQueue`);
      assert.equal(dead.body, dlqBody);
      assert.equal(dead.messageId, dlqId);
      assert.equal(dead.deadLetterReason, dlqReason);
      assert.equal(dead.deadLetterErrorDescription, dlqDescription);
      await deadLetters.completeMessage(dead);
      await assertEmpty(deadLetters, `${queue}/$DeadLetterQueue`);
    } finally {
      await deadLetters.close();
    }

    // Deferred retrieval by sequence number.
    const deferBody = `smoke-defer-${randomUUID()}`;
    const deferId = `id-${randomUUID()}`;
    await sender.sendMessages({ body: deferBody, messageId: deferId });
    const toDefer = await receiveOne(receiver, queue);
    const sequenceNumber = toDefer.sequenceNumber;
    assert.ok(sequenceNumber, "deferred message is missing a sequence number");
    await receiver.deferMessage(toDefer);
    await assertEmpty(receiver, queue);

    const deferred = await receiver.receiveDeferredMessages(sequenceNumber);
    assert.equal(deferred.length, 1, `expected 1 deferred message, got ${deferred.length}`);
    const resumed = deferred[0];
    assert.equal(resumed.body, deferBody);
    assert.equal(resumed.messageId, deferId);
    assert.equal(resumed.sequenceNumber.toString(), sequenceNumber.toString());
    assert.equal(resumed.state, "deferred");
    await receiver.completeMessage(resumed);

    await assert.rejects(receiver.receiveDeferredMessages(sequenceNumber), (error) => {
      assert.equal(error.name, "ServiceBusError");
      assert.equal(error.code, "MessageNotFound");
      return true;
    });
    await assertEmpty(receiver, queue);
  } finally {
    await receiver.close();
    await sender.close();
  }
}

async function main() {
  const watchdog = setTimeout(() => {
    console.error(`javascript smoke: timed out after ${OVERALL_TIMEOUT_MS} ms`);
    process.exit(1);
  }, OVERALL_TIMEOUT_MS);
  watchdog.unref();
  let admin;
  let setupQueueName;
  try {
    const client = new ServiceBusClient(MESSAGING_CONNECTION_STRING, {
      retryOptions: {
        maxRetries: 2,
        retryDelayInMs: 200,
        maxRetryDelayInMs: 1000,
        timeoutInMs: 10000,
      },
    });
    try {
      if (nativePort === null) {
        admin = new ServiceBusAdministrationClient(ADMIN_CONNECTION_STRING, {
          retryOptions: { maxRetries: 0 },
        });
        setupQueueName = `SmokeMessagingQueue-${randomUUID()}`;
        await admin.createQueue(setupQueueName);
        await exerciseAdministration(admin);
        await exerciseMessaging(client, setupQueueName);
        await admin.deleteQueue(setupQueueName);
        setupQueueName = undefined;
      } else {
        await exerciseMessaging(client, NATIVE_QUEUE);
      }
    } finally {
      await client.close();
      if (admin && setupQueueName) {
        await admin.deleteQueue(setupQueueName).catch(() => {});
      }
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
