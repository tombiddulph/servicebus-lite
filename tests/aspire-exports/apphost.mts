import { createBuilder } from './.aspire/modules/aspire.mjs';

const builder = await createBuilder();
const bus = await builder.addServiceBusLite('messaging');
await builder.addExecutable('probe', 'node', '.', ['probe.mjs']).withReference(bus).waitFor(bus);

// Type-check the optional integrations without needing a tool package, volume or config file.
async function checkOptions() {
    await builder.addServiceBusLiteTool('tool', './feed');
    await builder.addServiceBusLite('configured').withConfigFile('Config.json');
    await bus.withDataVolume().withManagementUi({ enabled: true }).withDiagnostics();
    await bus.addQueue('orders').withQueueExplorerLink();
    await bus.addTopic('events').withTopicExplorerLink()
        .addSubscription('shipping').withSubscriptionExplorerLink().withSqlRule('all', '1=1');
}

await builder.build().run();
