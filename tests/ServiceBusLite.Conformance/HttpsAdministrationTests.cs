using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Azure.Messaging.ServiceBus.Administration;
using Azure.Core.Pipeline;
using ServiceBusLite.Administration;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class HttpsAdministrationTests
{
    [Fact]
    public async Task Sdk_manages_queues_over_pinned_https()
    {
        using var certificate = CreateCertificate();
        var pemPath = Path.Combine(Path.GetTempPath(), $"servicebus-lite-{Guid.NewGuid():N}.pem");
        await File.WriteAllTextAsync(pemPath, ToPem(certificate));
        try
        {
            using var broker = new AmqpHost(5672);
            await using var server = await QueueAdministrationServer.StartAsync(
                reader: broker.CreateManagementReader(), httpsCertificatePath: pemPath);
            Assert.Equal("https", server.Endpoint.Scheme);
            using var http = new HttpClient(new HttpClientHandler
            {
                ServerCertificateCustomValidationCallback = (_, presented, _, errors) =>
                    (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) == 0 &&
                    presented is not null && presented.RawData.AsSpan().SequenceEqual(certificate.RawData)
            });
            using var request = new HttpRequestMessage(HttpMethod.Get, new Uri(server.Endpoint, "/$explorer/"));
            request.Headers.Add("Origin", $"http://127.0.0.1:{server.Port}");
            using var response = await http.SendAsync(request);
            Assert.Equal(System.Net.HttpStatusCode.Forbidden, response.StatusCode);
            Assert.True(ExplorerHosting.ValidOrigin($"https://127.0.0.1:{server.Port}", "https"));
            var options = new ServiceBusAdministrationClientOptions
            {
                Transport = new HttpClientTransport(http),
                Retry = { MaxRetries = 0, NetworkTimeout = TimeSpan.FromSeconds(10) }
            };
            var client = new ServiceBusAdministrationClient(
                $"Endpoint=sb://127.0.0.1:{server.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;",
                options);
            const string queue = "https-orders";
            Assert.Equal(queue, (await client.CreateQueueAsync(queue)).Value.Name);
            Assert.Equal(queue, (await client.GetQueueAsync(queue)).Value.Name);
            Assert.Contains(await client.GetQueuesAsync().ToListAsync(), item => item.Name == queue);
            var properties = (await client.GetQueueAsync(queue)).Value;
            properties.MaxDeliveryCount = 4;
            Assert.Equal(4, (await client.UpdateQueueAsync(properties)).Value.MaxDeliveryCount);
            await client.DeleteQueueAsync(queue);
            Assert.Null(server.Store.Get(queue));
        }
        finally
        {
            File.Delete(pemPath);
        }
    }

    [Fact]
    public async Task Invalid_pem_is_rejected()
    {
        var pemPath = Path.Combine(Path.GetTempPath(), $"servicebus-lite-{Guid.NewGuid():N}.pem");
        await File.WriteAllTextAsync(pemPath, "not a PEM certificate");
        try
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                QueueAdministrationServer.StartAsync(httpsCertificatePath: pemPath));
        }
        finally
        {
            File.Delete(pemPath);
        }
    }

    private static X509Certificate2 CreateCertificate()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=127.0.0.1", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        var san = new SubjectAlternativeNameBuilder();
        san.AddIpAddress(System.Net.IPAddress.Loopback);
        request.CertificateExtensions.Add(san.Build());
        using var generated = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddMinutes(-1), DateTimeOffset.UtcNow.AddDays(1));
        return X509Certificate2.CreateFromPem(generated.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
    }

    private static string ToPem(X509Certificate2 certificate)
    {
        using var key = certificate.GetRSAPrivateKey();
        return certificate.ExportCertificatePem() + "\n" + key!.ExportPkcs8PrivateKeyPem();
    }
}
