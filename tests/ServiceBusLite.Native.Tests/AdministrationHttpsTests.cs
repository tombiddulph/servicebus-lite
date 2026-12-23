using System.Net;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using ServiceBusLite.Native.Administration;
using Xunit;

namespace ServiceBusLite.Native.Tests;

[Collection("administration")]
public sealed class AdministrationHttpsTests
{
    [Fact]
    public async Task Https_administration_serves_health_and_atom_over_pinned_certificate()
    {
        using X509Certificate2 certificate = CreateCertificate();
        string pemPath = Path.Combine(Path.GetTempPath(), $"sbl-admin-{Guid.NewGuid():N}.pem");
        await File.WriteAllTextAsync(pemPath, ToPem(certificate, includePrivateKey: true));
        try
        {
            await using var server = await NativeAdministrationServer.StartAsync(
                isReady: () => true, httpsCertificatePath: pemPath);
            Assert.Equal("https", server.Endpoint.Scheme);
            using var http = new HttpClient(new HttpClientHandler
            {
                ServerCertificateCustomValidationCallback = (_, presented, _, errors) =>
                    (errors & ~SslPolicyErrors.RemoteCertificateChainErrors) == 0 &&
                    presented is not null &&
                    presented.RawData.AsSpan().SequenceEqual(certificate.RawData)
            });

            using (var health = await http.GetAsync(new Uri(server.Endpoint, "/health")))
            {
                Assert.Equal(HttpStatusCode.OK, health.StatusCode);
            }

            using (var put = await AdministrationTestSupport.PutAtomAsync(
                http, new Uri(server.Endpoint, "/https-queue").ToString(), AdministrationTestSupport.QueueEntry("4")))
            {
                Assert.Equal(HttpStatusCode.OK, put.StatusCode);
            }

            using (var get = await http.GetAsync(new Uri(server.Endpoint, "/https-queue")))
            {
                Assert.Equal(HttpStatusCode.OK, get.StatusCode);
                Assert.Contains("https-queue", await get.Content.ReadAsStringAsync(), StringComparison.Ordinal);
            }

            using (var explorer = await http.GetAsync(new Uri(server.Endpoint, "/$explorer/")))
            {
                Assert.Equal(HttpStatusCode.NotFound, explorer.StatusCode);
            }
        }
        finally
        {
            File.Delete(pemPath);
        }
    }

    [Fact]
    public async Task Invalid_missing_or_public_only_pem_is_rejected_with_certificate_error()
    {
        string missing = Path.Combine(Path.GetTempPath(), $"sbl-missing-{Guid.NewGuid():N}.pem");
        await AssertCertificateErrorAsync(missing);

        string invalid = Path.Combine(Path.GetTempPath(), $"sbl-invalid-{Guid.NewGuid():N}.pem");
        await File.WriteAllTextAsync(invalid, "not a PEM certificate");
        try
        {
            await AssertCertificateErrorAsync(invalid);
        }
        finally
        {
            File.Delete(invalid);
        }

        using X509Certificate2 certificate = CreateCertificate();
        string publicOnly = Path.Combine(Path.GetTempPath(), $"sbl-public-{Guid.NewGuid():N}.pem");
        await File.WriteAllTextAsync(publicOnly, ToPem(certificate, includePrivateKey: false));
        try
        {
            await AssertCertificateErrorAsync(publicOnly);
        }
        finally
        {
            File.Delete(publicOnly);
        }
    }

    [Fact]
    public async Task Expired_pem_is_rejected_with_certificate_error()
    {
        using X509Certificate2 certificate = CreateCertificate(
            DateTimeOffset.UtcNow.AddDays(-2), DateTimeOffset.UtcNow.AddDays(-1));
        string path = Path.Combine(Path.GetTempPath(), $"sbl-expired-{Guid.NewGuid():N}.pem");
        await File.WriteAllTextAsync(path, ToPem(certificate, includePrivateKey: true));
        try
        {
            await AssertCertificateErrorAsync(path);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static async Task AssertCertificateErrorAsync(string path)
    {
        using var store = new ServiceBusLite.Administration.QueueMetadataStore();
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            NativeAdministrationServer.StartAsync(store, isReady: () => true, httpsCertificatePath: path));
        Assert.Equal(NativeAdministrationServer.CertificateError, error.Message);
        Assert.True(store.TryAdd(new ServiceBusLite.Administration.QueueMetadata(
            "store-usable", """<QueueDescription />""")));
    }

    private static X509Certificate2 CreateCertificate(DateTimeOffset? notBefore = null, DateTimeOffset? notAfter = null)
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=127.0.0.1", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
        var san = new SubjectAlternativeNameBuilder();
        san.AddIpAddress(IPAddress.Loopback);
        san.AddDnsName("localhost");
        request.CertificateExtensions.Add(san.Build());
        using X509Certificate2 generated = request.CreateSelfSigned(
            notBefore ?? DateTimeOffset.UtcNow.AddMinutes(-5),
            notAfter ?? DateTimeOffset.UtcNow.AddDays(1));
        return X509Certificate2.CreateFromPem(
            generated.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
    }

    private static string ToPem(X509Certificate2 certificate, bool includePrivateKey)
    {
        if (!includePrivateKey)
        {
            return certificate.ExportCertificatePem();
        }

        using var key = certificate.GetRSAPrivateKey();
        return certificate.ExportCertificatePem() + "\n" + key!.ExportPkcs8PrivateKeyPem();
    }
}
