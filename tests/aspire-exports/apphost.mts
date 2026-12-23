import { createBuilder } from './.aspire/modules/aspire.mjs';

const builder = await createBuilder();
const bus = await builder.addServiceBusLite('messaging');
await builder.addExecutable('probe', 'node', '.', ['probe.mjs']).withReference(bus).waitFor(bus);

// Type-check the optional integrations without needing a tool package, volume or config file.
async function checkOptions() {
    const tool = await builder.addServiceBusLiteTool('tool')
        .withToolDiagnostics()
        .withToolOperationLogs({ enabled: true })
        .withToolDataPath('tool.db')
        .withToolManagementUi({ enabled: true, explorerHostProjectOrExecutable: 'Explorer.csproj' });
    await tool.addToolQueue('tool-orders', { requiresSession: true, resourceName: 'tool-orders' });
    await tool.addToolTopic('tool-events', { status: 'SendDisabled', resourceName: 'tool-events' })
        .addSubscription('tool-shipping', { status: 'ReceiveDisabled' });
    await builder.addServiceBusLiteTool('toolFromFeed', { packageSource: './feed' })
        .withToolConfigFile('Config.json');
    await builder.addServiceBusLite('configured').withConfigFile('Config.json');
    await builder.addServiceBusLite('local').withLocalImage({ tag: 'custom' }).withDataBindMount('./data');
    await bus.withDataVolume().withManagementUi({ enabled: true }).withDiagnostics().withOperationLogs({ enabled: true });
    await bus.addQueue('orders', { requiresSession: true, status: 'Active', resourceName: 'orders-q' })
        .withQueueExplorerLink()
        .withDashboardCommands();
    await bus.addTopic('events', { requiresDuplicateDetection: true, status: 'Active' })
        .withTopicExplorerLink()
        .addSubscription('shipping', { requiresSession: true, status: 'Active' })
        .withSubscriptionExplorerLink()
        .withSubscriptionDashboardCommands()
        .withSqlRule('all', '1=1')
        .withSimpleCorrelationRule('corr', { correlationId: '123', label: 'priority' });
}

await builder.build().run();
