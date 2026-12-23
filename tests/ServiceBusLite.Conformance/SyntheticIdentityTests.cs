using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text.Json;
using Amqp;
using Amqp.Sasl;
using ServiceBusLite.Security;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class SyntheticIdentityTests
{
    private const string Header = "sbl-0123456789abcdef0123456789abcdef";
    private const string Audience = "amqps://127.0.0.1/orders";
    private const string Query = "/identity?api-version=2019-08-01&resource=https%3A%2F%2Fservicebus.azure.net";

    [Fact]
    public void Disabled_by_default_and_ignores_ambient_client_settings()
    {
        Assert.Null(LocalSecurityLoader.Load(key => key is "IDENTITY_HEADER" or "IDENTITY_ENDPOINT" ? Header : null));
    }

    [Theory]
    [InlineData(null, Header, null, null, null)]
    [InlineData("5301", null, null, null, null)]
    [InlineData("0", Header, null, null, null)]
    [InlineData("65536", Header, null, null, null)]
    [InlineData("5301", "wrong-header", null, null, null)]
    [InlineData("5301", Header, null, null, null)]
    [InlineData("5301", Header, "true", "cert", null)]
    [InlineData("5301", Header, "invalid", "cert", null)]
    [InlineData("5301", Header, null, "cert", "policies")]
    public void Invalid_settings_fail_closed(string? port, string? header, string? bind, string? cert, string? policies)
    {
        var error = Assert.Throws<LocalSecurityConfigurationException>(() => LocalSecurityLoader.Load(key => key switch
        {
            "SERVICEBUSLITE_IDENTITY_PORT" => port,
            "SERVICEBUSLITE_IDENTITY_HEADER" => header,
            "SERVICEBUSLITE_CONTAINER_BIND" => bind,
            "SERVICEBUSLITE_TLS_CERT_PATH" => cert,
            "SERVICEBUSLITE_SAS_POLICIES_PATH" => policies,
            _ => null
        }));
        Assert.Contains("identity", error.Message, StringComparison.OrdinalIgnoreCase);
        if (header is not null)
        {
            Assert.DoesNotContain(header, error.Message);
        }
    }

    [Fact]
    public void Bearer_is_local_scoped_and_expires_even_after_renewal()
    {
        var identity = Create();
        var now = DateTimeOffset.FromUnixTimeSeconds(1_800_000_000);
        var first = identity.Issue(now);
        Assert.Equal(first, identity.Issue(now.AddMinutes(1)));
        Assert.False(Create().Validate("jwt", Audience, first.Value, now).IsValid);
        Assert.False(identity.Validate("servicebus.windows.net:sastoken", Audience, first.Value, now).IsValid);
        Assert.False(identity.Validate("jwt", "sb://other.invalid/orders", first.Value, now).IsValid);
        Assert.False(identity.Validate("jwt", Audience, "unissued", now).IsValid);
        var grant = identity.Validate("jwt", Audience, first.Value, now).Grant;
        Assert.NotNull(grant);
        Assert.True(grant.Covers("/orders", SasRights.Send | SasRights.Listen, now));
        Assert.False(grant.Covers("/orders", SasRights.Manage, now));
        Assert.False(grant.Covers("/other", SasRights.Listen, now));
        var later = now.AddMinutes(56);
        var second = identity.Issue(later);
        Assert.NotEqual(first.Value, second.Value);
        Assert.True(identity.Validate("jwt", Audience, first.Value, later).IsValid);
        Assert.False(identity.Validate("jwt", Audience, first.Value, first.Expiry).IsValid);
        Assert.True(identity.Validate("jwt", Audience, second.Value, first.Expiry).IsValid);
    }

    [Fact]
    public async Task Occupied_identity_port_fails_without_falling_back_to_another_listener()
    {
        using var occupied = new TcpListener(IPAddress.Loopback, 0);
        occupied.Start();
        var identity = Create(((IPEndPoint)occupied.LocalEndpoint).Port);
        var failure = await Assert.ThrowsAnyAsync<IOException>(() => identity.StartAsync());
        var socket = Assert.IsType<SocketException>(failure.GetBaseException());
        Assert.Equal(SocketError.AddressAlreadyInUse, socket.SocketErrorCode);
    }

    [Fact]
    public async Task Anonymous_AMQPS_connection_cannot_send_without_an_identity_grant()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=127.0.0.1", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        var now = DateTimeOffset.UtcNow;
        using var security = new LocalSecurityOptions(null, null, request.CreateSelfSigned(now.AddMinutes(-1), now.AddHours(1)))
        {
            Identity = Create()
        };
        var port = FreePort();
        using var host = new AmqpHost(port, security: security);
        host.Start();
        var factory = new ConnectionFactory { SASL = { Profile = SaslProfile.Anonymous } };
        factory.SSL.RemoteCertificateValidationCallback = (_, presented, _, _) =>
            presented is not null && presented.GetRawCertData().AsSpan().SequenceEqual(security.TlsCertificate!.RawData);
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var connection = await factory.CreateAsync(new Address($"amqps://127.0.0.1:{port}"), timeout.Token);
        try
        {
            var sender = new SenderLink(new Session(connection), "anonymous", "orders");
            using var message = new Message("synthetic");
            var failure = await Assert.ThrowsAsync<AmqpException>(() => sender.SendAsync(message, TimeSpan.FromSeconds(5)));
            Assert.Equal("amqp:unauthorized-access", failure.Error.Condition.ToString());
        }
        finally
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Only_a_local_app_service_request_for_service_bus_receives_a_ticket()
    {
        var identity = Create();
        await using var server = await identity.StartAsync();
        using var client = new HttpClient(new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false })
        {
            BaseAddress = new Uri($"http://127.0.0.1:{identity.Port}"),
            Timeout = TimeSpan.FromSeconds(5)
        };

        await Reject(HttpStatusCode.Forbidden, header: null);
        await Reject(HttpStatusCode.Forbidden, header: "incorrect");
        await Reject(HttpStatusCode.Forbidden, extra: ("X-IDENTITY-HEADER", Header));
        await Reject(HttpStatusCode.NotFound, extra: ("Origin", "http://localhost"));
        await Reject(HttpStatusCode.NotFound, extra: ("Sec-Fetch-Site", "same-origin"));
        await Reject(HttpStatusCode.NotFound, extra: ("Host", $"other.invalid:{identity.Port}"));
        await Reject(HttpStatusCode.NotFound, path: "/other");
        await Reject(HttpStatusCode.MethodNotAllowed, method: HttpMethod.Post);
        await Reject(HttpStatusCode.BadRequest, path: Query.Replace("2019-08-01", "2020-01-01"));
        await Reject(HttpStatusCode.BadRequest, path: Query.Replace("servicebus.azure.net", "other.invalid"));
        await Reject(HttpStatusCode.BadRequest, path: Query + "&resource=other");
        await Reject(HttpStatusCode.BadRequest, path: Query + "&client_id=selector");

        using var request = new HttpRequestMessage(HttpMethod.Get, Query);
        request.Headers.Add("X-IDENTITY-HEADER", Header);
        using var response = await client.SendAsync(request);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.True(response.Headers.CacheControl?.NoStore);
        using var json = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        var payload = json.RootElement;
        Assert.Equal(["access_token", "expires_on", "resource", "token_type"],
            payload.EnumerateObject().Select(property => property.Name).Order(StringComparer.Ordinal));
        var token = payload.GetProperty("access_token").GetString();
        Assert.Equal("Bearer", payload.GetProperty("token_type").GetString());
        Assert.Equal("https://servicebus.azure.net", payload.GetProperty("resource").GetString());
        Assert.True(long.TryParse(payload.GetProperty("expires_on").GetString(), out _));
        Assert.True(identity.Validate("jwt", Audience, token, DateTimeOffset.UtcNow).IsValid);

        async Task Reject(HttpStatusCode expected, string path = Query, string? header = Header,
            (string Key, string Value)? extra = null, HttpMethod? method = null)
        {
            using var bad = new HttpRequestMessage(method ?? HttpMethod.Get, path);
            if (header is not null)
            {
                bad.Headers.Add("X-IDENTITY-HEADER", header);
            }

            if (extra is { } pair)
            {
                bad.Headers.Add(pair.Key, pair.Value);
            }

            using var result = await client.SendAsync(bad);
            Assert.Equal(expected, result.StatusCode);
            Assert.Empty(await result.Content.ReadAsStringAsync());
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static SyntheticIdentity Create(int? port = null)
    {
        port ??= FreePort();
        return SyntheticIdentity.Load(key => key switch
        {
            "SERVICEBUSLITE_IDENTITY_PORT" => port.Value.ToString(System.Globalization.CultureInfo.InvariantCulture),
            "SERVICEBUSLITE_IDENTITY_HEADER" => Header,
            _ => null
        })!;
    }
}
