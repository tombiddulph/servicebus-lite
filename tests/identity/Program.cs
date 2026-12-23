using System.Net;
using System.Net.Security;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Identity;
using Azure.Messaging.ServiceBus;

const string endpoint = "http://127.0.0.1:15303/identity";
if (Environment.GetEnvironmentVariable("IDENTITY_ENDPOINT") != endpoint ||
    Environment.GetEnvironmentVariable("AZURE_TOKEN_CREDENTIALS") != "ManagedIdentityCredential" ||
    Environment.GetEnvironmentVariable("IDENTITY_HEADER") is not { Length: 36 })
{
    throw new InvalidOperationException("Run via tests/identity/run.sh in an isolated environment.");
}

var mode = args.Single();
using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
var ct = timeout.Token;
if (mode == "wrong-header")
{
    var observer = new IdentityResponseObserver();
    using var http = new HttpClient(observer);
    var identity = new ManagedIdentityCredential(new ManagedIdentityCredentialOptions(ManagedIdentityId.SystemAssigned)
    {
        Transport = new HttpClientTransport(http)
    });
    try
    {
        await identity.GetTokenAsync(new TokenRequestContext(["https://servicebus.azure.net/.default"]), ct);
    }
    catch (AuthenticationFailedException) when (observer.Status == HttpStatusCode.Forbidden)
    {
        Console.WriteLine("Rejected incorrect identity header");
        return;
    }
    throw new InvalidOperationException("Unexpected token with incorrect header.");
}
var host = mode == "wrong-name" ? "localhost" : "127.0.0.1";
var options = new ServiceBusClientOptions
{
    CustomEndpointAddress = new Uri($"amqps://{host}:15671"),
    RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) }
};
var expected = mode switch
{
    "wrong-name" => SslPolicyErrors.RemoteCertificateNameMismatch,
    "untrusted" => SslPolicyErrors.RemoteCertificateChainErrors,
    _ => SslPolicyErrors.None
};
var observed = SslPolicyErrors.None;
if (expected != SslPolicyErrors.None)
{
    options.CertificateValidationCallback = (_, _, _, errors) =>
    {
        observed = errors;
        return errors == SslPolicyErrors.None;
    };
}
await using var client = mode switch
{
    "managed" or "wrong-name" or "untrusted" => new ServiceBusClient(host,
        new ManagedIdentityCredential(ManagedIdentityId.SystemAssigned), options),
    "default" => new ServiceBusClient(host, new DefaultAzureCredential(), options),
    "invalid" or "invalid-receive" => new ServiceBusClient(host, new InvalidCredential(), options),
    "sas" => new ServiceBusClient($"Endpoint=sb://{host};SharedAccessKeyName=test;SharedAccessKey=synthetic;", options),
    _ => throw new ArgumentException("Unknown probe")
};
if (mode == "invalid-receive")
{
    await using var denied = client.CreateReceiver("orders");
    try
    {
        await denied.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
    }
    catch (UnauthorizedAccessException)
    {
        return;
    }
    throw new InvalidOperationException("Unauthorised receive was not rejected.");
}
await using var sender = client.CreateSender("orders");
var id = Guid.NewGuid().ToString("N");
try
{
    await sender.SendMessageAsync(new ServiceBusMessage("synthetic") { MessageId = id }, ct);
}
catch (UnauthorizedAccessException) when (mode is "invalid" or "sas")
{
    return;
}
catch (Exception) when (expected != SslPolicyErrors.None && observed == expected && !ct.IsCancellationRequested)
{
    return;
}
if (mode is not ("managed" or "default"))
{
    throw new InvalidOperationException("Expected the connection or send to fail.");
}

await using var receiver = client.CreateReceiver("orders");
var delivery = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
if (delivery?.MessageId != id || delivery.Body.ToString() != "synthetic")
{
    throw new InvalidOperationException("Missing or unexpected message.");
}

await receiver.AbandonMessageAsync(delivery, cancellationToken: ct);
var retry = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5), ct);
if (retry?.MessageId != id || retry.DeliveryCount != 2)
{
    throw new InvalidOperationException("Unexpected redelivery.");
}

await receiver.CompleteMessageAsync(retry, ct);
if (await receiver.PeekMessageAsync(cancellationToken: ct) is not null)
{
    throw new InvalidOperationException("Completion left a message.");
}

internal sealed class IdentityResponseObserver() : DelegatingHandler(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false })
{
    public HttpStatusCode? Status { get; private set; }

    protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
    {
        if (request.RequestUri?.GetLeftPart(UriPartial.Path) != "http://127.0.0.1:15303/identity")
        {
            throw new InvalidOperationException("Unexpected identity request destination.");
        }

        var response = await base.SendAsync(request, cancellationToken);
        Status = response.StatusCode;
        return response;
    }
}

internal sealed class InvalidCredential : TokenCredential
{
    public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken) =>
        new("unissued-synthetic", DateTimeOffset.UtcNow.AddHours(1));

    public override ValueTask<AccessToken> GetTokenAsync(TokenRequestContext requestContext, CancellationToken cancellationToken) =>
        ValueTask.FromResult(GetToken(requestContext, cancellationToken));
}
