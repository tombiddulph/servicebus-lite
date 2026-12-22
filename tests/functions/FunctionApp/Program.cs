using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var host = new HostBuilder()
    .ConfigureFunctionsWorkerDefaults()
    .ConfigureServices(services =>
    {
        var connection = Environment.GetEnvironmentVariable("ServiceBus")
            ?? throw new InvalidOperationException("The ServiceBus app setting is required.");
        services.AddSingleton(new ServiceBusClient(connection));
        services.AddSingleton(provider =>
            provider.GetRequiredService<ServiceBusClient>().CreateSender("Receipts"));
    })
    .Build();

await host.RunAsync();
