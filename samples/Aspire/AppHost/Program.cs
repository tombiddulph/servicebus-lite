var builder = DistributedApplication.CreateBuilder(args);
var messaging = builder.AddServiceBusLite("messaging").WithManagementUi();
messaging.AddQueue("orders").WithExplorerLink();
if (bool.TryParse(builder.Configuration["ServiceBusLite:Diagnostics"], out var diagnostics) && diagnostics)
{
    messaging.WithDiagnostics();
}
if (builder.Configuration["ServiceBusLite:ImageTag"] is { Length: > 0 } tag)
{
    messaging.WithLocalImage(tag);
}

builder.AddDotnetProject("api", "../Api/Api.csproj")
    .WithHttpEndpoint()
    .WithReference(messaging)
    .WaitFor(messaging, WaitBehavior.StopOnResourceUnavailable);

builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(messaging)
    .WaitFor(messaging, WaitBehavior.StopOnResourceUnavailable);

builder.Build().Run();
