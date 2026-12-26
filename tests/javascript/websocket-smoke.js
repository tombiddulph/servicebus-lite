// Run against a broker with AMQP WebSockets enabled and an empty native-smoke queue.
const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { readFileSync } = require("node:fs");
const { ServiceBusClient } = require("@azure/service-bus");
const WebSocket = require("ws");

const [portArgument, certificatePath] = process.argv.slice(2);
if (!/^[0-9]+$/.test(portArgument || "") ||
    Number(portArgument) < 1 || Number(portArgument) > 65535 ||
    process.argv.length !== 4 || !certificatePath) {
  console.error("Usage: node websocket-smoke.js HTTPS_PORT SERVER_CERT_PEM");
  process.exit(2);
}
const port = Number(portArgument);
const attempts = [];
const opened = [];

// Observe the real constructor and negotiated subprotocol used by the SDK.
class ObservedWebSocket extends WebSocket {
  constructor(url, protocols, options) {
    attempts.push({ url, protocols });
    super(url, protocols, options);
    this.addEventListener("open", () => opened.push(this.protocol));
  }
}

async function main() {
  const watchdog = setTimeout(() => {
    console.error("javascript websocket smoke: timed out after 60 seconds");
    process.exit(1);
  }, 60000);
  watchdog.unref();
  const connectionString =
    `Endpoint=sb://127.0.0.1:${port};SharedAccessKeyName=RootManageSharedAccessKey;` +
    "SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
  const client = new ServiceBusClient(connectionString, {
    webSocketOptions: {
      webSocket: ObservedWebSocket,
      webSocketConstructorOptions: { ca: readFileSync(certificatePath) },
    },
    retryOptions: { maxRetries: 0, timeoutInMs: 10000 },
  });
  const sender = client.createSender("native-smoke");
  const receiver = client.createReceiver("native-smoke", { receiveMode: "peekLock" });
  try {
    const body = `websocket-${randomUUID()}`;
    const messageId = randomUUID();
    await sender.sendMessages({ body, messageId });
    const messages = await receiver.receiveMessages(1, { maxWaitTimeInMs: 10000 });
    assert.equal(messages.length, 1, "expected one message over WebSocket");
    assert.equal(messages[0].body, body);
    assert.equal(messages[0].messageId, messageId);
    await receiver.completeMessage(messages[0]);
    assert.equal((await receiver.receiveMessages(1, { maxWaitTimeInMs: 2000 })).length, 0);

    assert.ok(attempts.length > 0, "SDK did not construct a WebSocket");
    for (const attempt of attempts) {
      assert.equal(attempt.url, `wss://127.0.0.1:${port}/$servicebus/websocket`);
      assert.deepEqual(attempt.protocols, ["AMQPWSB10"]);
    }
    assert.ok(opened.length > 0, "WebSocket did not open");
    assert.ok(opened.every((protocol) => protocol === "AMQPWSB10"),
      `unexpected negotiated WebSocket protocol: ${opened}`);
  } finally {
    try {
      await client.close();
    } finally {
      clearTimeout(watchdog);
    }
  }
  console.log("javascript websocket smoke: OK");
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
