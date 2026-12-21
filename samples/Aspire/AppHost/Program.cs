var builder = DistributedApplication.CreateBuilder(args);
var messaging = builder.AddServiceBusLite("messaging");
if (builder.Configuration["ServiceBusLite:ImageTag"] is { Length: > 0 } tag)
{
    messaging.WithImageTag(tag);
}

builder.AddDotnetProject("api", "../Api/Api.csproj")
    .WithHttpEndpoint()
    .WithReference(messaging)
    .WaitFor(messaging, WaitBehavior.StopOnResourceUnavailable);

builder.AddDotnetProject("worker", "../Worker/Worker.csproj")
    .WithReference(messaging)
    .WaitFor(messaging, WaitBehavior.StopOnResourceUnavailable);

builder.Build().Run();
