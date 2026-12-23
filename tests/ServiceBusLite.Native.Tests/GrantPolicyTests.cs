using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using ServiceBusLite.Native.Security;
using ServiceBusLite.Security;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class GrantPolicyTests
{
    private const string Header = "sbl-0123456789abcdef0123456789abcdef";
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Constructor_rejects_missing_or_unsecured_settings()
    {
        Assert.Throws<ArgumentNullException>(() => new NativeGrants(null!));

        using var certificate = CreateCertificate();
        using var policies = CreateSecurity(CreateKey(), "Send");
        var policySet = policies.Policies!;

        using var tlsOnly = new LocalSecurityOptions(null, null, certificate);
        Assert.Throws<ArgumentException>(() => new NativeGrants(tlsOnly));
        using var policiesWithoutTls = new LocalSecurityOptions(policySet, "127.0.0.1", null);
        Assert.Throws<ArgumentException>(() => new NativeGrants(policiesWithoutTls));
        using var policiesWithoutHost = new LocalSecurityOptions(policySet, null, certificate);
        Assert.Throws<ArgumentException>(() => new NativeGrants(policiesWithoutHost));
        using var identityWithoutTls = new LocalSecurityOptions(null, null, null)
        {
            Identity = CreateIdentity()
        };
        Assert.Throws<ArgumentException>(() => new NativeGrants(identityWithoutTls));
        using var identityWithPolicies = new LocalSecurityOptions(policySet, "127.0.0.1", certificate)
        {
            Identity = CreateIdentity()
        };
        Assert.Throws<ArgumentException>(() => new NativeGrants(identityWithPolicies));
    }

    [Fact]
    public void Sas_grants_are_connection_scoped_and_preserve_scope_rights_and_expiry()
    {
        var key = CreateKey();
        var now = Start.AddHours(1);
        var expiry = now.AddMinutes(5);
        using var security = CreateSecurity(key, "Send,Listen");
        var grants = new NativeGrants(security);
        NativeCbsTokenValidator validator = grants.Validate;
        grants.Open(1);
        grants.Open(2);

        var token = CreateToken("amqps://127.0.0.1/orders", "root", key, expiry);
        var accepted = validator(1, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", token, now);
        Assert.True(accepted.IsValid);
        Assert.True(grants.IsAuthorized(1, "orders", SasRights.Send, now));
        Assert.True(grants.IsAuthorized(1, "ORDERS/$deadletterqueue", SasRights.Listen, now));
        Assert.False(grants.IsAuthorized(1, "orders", SasRights.Manage, now));
        Assert.True(grants.IsAuthorized(1, "orders", SasRights.Send | SasRights.Listen, now));
        Assert.False(grants.IsAuthorized(1, "orders2", SasRights.Send, now));
        Assert.False(grants.IsAuthorized(1, "archive/orders", SasRights.Send, now));
        Assert.False(grants.IsAuthorized(2, "orders", SasRights.Send, now));
        Assert.False(grants.IsAuthorized(3, "orders", SasRights.Send, now));
        Assert.True(grants.IsAuthorized(1, "orders", SasRights.Send, expiry.AddTicks(-1)));
        Assert.False(grants.IsAuthorized(1, "orders", SasRights.Send, expiry));

        Assert.False(validator(2, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", token, expiry).IsValid);
        var expired = CreateToken("amqps://127.0.0.1/orders", "root", key, now.AddMinutes(-1));
        Assert.False(validator(2, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", expired, now).IsValid);
        Assert.False(validator(2, "jwt", "amqp://127.0.0.1/orders", token, now).IsValid);
        Assert.False(validator(2, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/other", token, now).IsValid);
        Assert.False(validator(2, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", "bad-token", now).IsValid);
    }

    [Fact]
    public void Reauthorizing_same_scope_and_rights_replaces_expiry_without_touching_other_scopes()
    {
        var key = CreateKey();
        var now = Start.AddHours(1);
        using var security = CreateSecurity(key, "Send");
        var grants = new NativeGrants(security);
        grants.Open(1);

        var original = now.AddSeconds(30);
        var later = now.AddMinutes(5);
        var orders = CreateToken("amqps://127.0.0.1/orders", "root", key, original);
        var events = CreateToken("amqps://127.0.0.1/events", "root", key, now.AddSeconds(10));
        Assert.True(grants.Validate(1, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", orders, now).IsValid);
        Assert.True(grants.Validate(1, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/events", events, now).IsValid);
        var extended = CreateToken("amqps://127.0.0.1/ORDERS", "root", key, later);
        Assert.True(grants.Validate(1, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", extended, now).IsValid);
        Assert.True(grants.IsAuthorized(1, "events", SasRights.Send, now.AddSeconds(9)));
        Assert.False(grants.IsAuthorized(1, "events", SasRights.Send, now.AddSeconds(10)));
        Assert.True(grants.IsAuthorized(1, "orders", SasRights.Send, original));
        Assert.True(grants.IsAuthorized(1, "orders", SasRights.Send, later.AddTicks(-1)));
        Assert.False(grants.IsAuthorized(1, "orders", SasRights.Send, later));
    }

    [Fact]
    public void Closing_connection_removes_grants_and_late_validation_cannot_resurrect_them()
    {
        var key = CreateKey();
        var now = Start.AddHours(1);
        var expiry = now.AddMinutes(5);
        using var security = CreateSecurity(key, "Send,Listen");
        var grants = new NativeGrants(security);
        var token = CreateToken("amqps://127.0.0.1/orders", "root", key, expiry);

        grants.Open(1);
        Assert.True(grants.Validate(1, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", token, now).IsValid);
        Assert.True(grants.IsAuthorized(1, "orders", SasRights.Send, now));

        grants.Close(1);
        Assert.False(grants.IsAuthorized(1, "orders", SasRights.Send, now));
        Assert.False(grants.Validate(1, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", token, now).IsValid);
        Assert.False(grants.IsAuthorized(1, "orders", SasRights.Send, now));
        grants.Close(1);
        grants.Close(99);
        Assert.False(grants.Validate(99, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", token, now).IsValid);

        grants.Open(1);
        Assert.False(grants.IsAuthorized(1, "orders", SasRights.Send, now));
        Assert.True(grants.Validate(1, "servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders", token, now).IsValid);
        Assert.True(grants.IsAuthorized(1, "orders", SasRights.Listen, now));
    }

    [Fact]
    public void Synthetic_identity_grants_are_local_scoped_and_not_manage()
    {
        var now = Start.AddHours(1);
        var identity = CreateIdentity();
        using var certificate = CreateCertificate();
        using var security = new LocalSecurityOptions(null, null, certificate)
        {
            Identity = identity
        };
        var grants = new NativeGrants(security);
        grants.Open(5);
        var ticket = identity.Issue(now);

        Assert.False(grants.Validate(5, "servicebus.windows.net:sastoken", "amqps://127.0.0.1/orders",
            ticket.Value, now).IsValid);
        Assert.False(grants.Validate(5, "jwt", "amqps://127.0.0.1/orders", "unissued", now).IsValid);
        Assert.False(grants.Validate(5, "jwt", "amqps://other.invalid/orders", ticket.Value, now).IsValid);
        Assert.True(grants.Validate(5, "jwt", "amqps://127.0.0.1/orders", ticket.Value, now).IsValid);
        Assert.True(grants.IsAuthorized(5, "orders", SasRights.Send, now));
        Assert.True(grants.IsAuthorized(5, "orders/$deadletterqueue", SasRights.Listen, now));
        Assert.False(grants.IsAuthorized(5, "orders", SasRights.Manage, now));
        Assert.False(grants.IsAuthorized(5, "other", SasRights.Send, now));
        Assert.False(grants.IsAuthorized(5, "orders", SasRights.Send, ticket.Expiry));

        grants.Close(5);
        Assert.False(grants.IsAuthorized(5, "orders", SasRights.Send, now));
        Assert.False(grants.Validate(5, "jwt", "amqps://127.0.0.1/orders", ticket.Value, now).IsValid);
    }

    private static string CreateKey() => Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));

    private static LocalSecurityOptions CreateSecurity(string key, string rights) =>
        new(SasPolicySet.Parse($$"""{"Policies":[{"Name":"root","Key":"{{key}}","Rights":"{{rights}}"}]}"""),
            "127.0.0.1", CreateCertificate());

    private static X509Certificate2 CreateCertificate()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        try
        {
            return X509Certificate2.CreateFromPem(
                certificate.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
        }
        finally
        {
            key.Dispose();
        }
    }

    private static SyntheticIdentity CreateIdentity() =>
        SyntheticIdentity.Load(name => name switch
        {
            "SERVICEBUSLITE_IDENTITY_PORT" => "5301",
            "SERVICEBUSLITE_IDENTITY_HEADER" => Header,
            _ => null
        })!;

    private static string CreateToken(string resource, string keyName, string key, DateTimeOffset expires)
    {
        var encodedResource = WebUtility.UrlEncode(resource);
        var expiry = expires.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(key));
        var signature = Convert.ToBase64String(hmac.ComputeHash(Encoding.UTF8.GetBytes($"{encodedResource}\n{expiry}")));
        return $"SharedAccessSignature sr={encodedResource}&sig={WebUtility.UrlEncode(signature)}&se={expiry}&skn={WebUtility.UrlEncode(keyName)}";
    }
}
