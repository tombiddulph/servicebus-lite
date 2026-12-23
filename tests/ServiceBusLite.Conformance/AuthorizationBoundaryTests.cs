using System.Net;
using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using System.Text;
using Amqp;
using ServiceBusLite.Security;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class AuthorizationBoundaryTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Entity_scope_covers_the_entity_and_its_subentities_but_not_sibling_names()
    {
        var connection = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Send, Start.AddMinutes(10)));

        foreach (var address in new[]
        {
            "orders", "ORDERS", "/orders/", "orders/$deadletterqueue", "orders%2Fdeadletterqueue"
        })
        {
            Assert.True(authorizations.IsAuthorized(connection, address, SasRights.Send, Start), address);
        }

        foreach (var address in new[]
        {
            "", "order", "orders2", "orders-archive", "archive/orders", "orders%252F%2524deadletterqueue"
        })
        {
            Assert.False(authorizations.IsAuthorized(connection, address, SasRights.Send, Start), address);
        }
    }

    [Fact]
    public void Namespace_scope_covers_every_entity_for_the_granted_rights_only()
    {
        var connection = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        authorizations.AddGrant(connection, new SasGrant(string.Empty, SasRights.Listen, Start.AddMinutes(10)));

        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Listen, Start));
        Assert.True(authorizations.IsAuthorized(connection, "events/subscriptions/sub/$deadletterqueue",
            SasRights.Listen, Start));
        Assert.True(authorizations.IsAuthorized(connection, "", SasRights.Listen, Start));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Send, Start));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Manage, Start));
    }

    [Fact]
    public void Rights_are_checked_per_grant_and_a_single_right_is_not_implied_by_another()
    {
        var connection = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Send, Start.AddMinutes(10)));

        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Send, Start));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Listen, Start));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Manage, Start));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Send | SasRights.Listen, Start));

        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Listen, Start.AddMinutes(10)));

        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Send, Start));
        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Listen, Start));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Manage, Start));
    }

    [Fact]
    public void Grant_is_denied_at_its_exact_expiry_instant()
    {
        var expires = Start.AddSeconds(30);
        var connection = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Send, expires));

        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Send, expires.AddTicks(-1)));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Send, expires));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Send, expires.AddTicks(1)));
    }

    [Fact]
    public void Expiry_of_one_grant_does_not_revoke_a_longer_lived_grant_for_other_rights()
    {
        var shortExpiry = Start.AddSeconds(30);
        var connection = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Send, shortExpiry));
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Listen, Start.AddMinutes(5)));

        var afterShort = shortExpiry.AddSeconds(1);
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Send, afterShort));
        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Listen, afterShort));
    }

    [Fact]
    public void Re_authorizing_the_same_scope_and_rights_replaces_the_earlier_expiry_case_insensitively()
    {
        var connection = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Send, Start.AddMinutes(10)));
        authorizations.AddGrant(connection, new SasGrant("ORDERS", SasRights.Send, Start.AddSeconds(5)));

        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Send, Start.AddSeconds(4)));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Send, Start.AddSeconds(5)));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Send, Start.AddMinutes(1)));
    }

    [Fact]
    public void Re_authorizing_the_same_scope_and_rights_can_extend_beyond_the_original_expiry()
    {
        var connection = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        var original = Start.AddSeconds(10);
        var extended = Start.AddMinutes(10);
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Send, original));
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Send, extended));

        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Send, original));
        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Send, extended.AddTicks(-1)));
        Assert.False(authorizations.IsAuthorized(connection, "orders", SasRights.Send, extended));
    }

    [Fact]
    public void Re_authorizing_a_different_entity_scope_does_not_replace_another_scope()
    {
        var connection = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Send, Start.AddMinutes(10)));
        authorizations.AddGrant(connection, new SasGrant("orders2", SasRights.Send, Start.AddSeconds(5)));

        Assert.True(authorizations.IsAuthorized(connection, "orders", SasRights.Send, Start.AddMinutes(1)));
        Assert.False(authorizations.IsAuthorized(connection, "orders2", SasRights.Send, Start.AddSeconds(5)));
    }

    [Fact]
    public void Grants_are_isolated_per_connection_and_absent_connections_are_denied()
    {
        var owner = NewConnection();
        var other = NewConnection();
        var authorizations = new ConnectionAuthorizations();
        Assert.False(authorizations.IsAuthorized(owner, "orders", SasRights.Send, Start));
        Assert.False(authorizations.IsAuthorized(null, "orders", SasRights.Send, Start));

        authorizations.AddGrant(owner, new SasGrant(string.Empty, SasRights.Manage, Start.AddMinutes(10)));

        Assert.True(authorizations.IsAuthorized(owner, "orders", SasRights.Manage, Start));
        Assert.False(authorizations.IsAuthorized(other, "orders", SasRights.Manage, Start));
        Assert.False(authorizations.IsAuthorized(other, "orders", SasRights.Send, Start));
        Assert.False(authorizations.IsAuthorized(null, "orders", SasRights.Manage, Start));
    }

    [Fact]
    public void Authorizer_uses_injected_time_and_denies_at_the_exact_expiry_instant()
    {
        var expires = Start.AddSeconds(45);
        var clock = new ControllableTimeProvider(Start);
        var connection = NewConnection();
        var authorizer = new LocalAuthorizer(new ConnectionAuthorizations(), clock);
        authorizer.Authorizations.AddGrant(connection, new SasGrant("orders", SasRights.Listen, expires));

        clock.Now = expires.AddTicks(-1);
        Assert.True(authorizer.IsAuthorized(connection, "orders/$deadletterqueue", SasRights.Listen));

        clock.Now = expires;
        Assert.False(authorizer.IsAuthorized(connection, "orders/$deadletterqueue", SasRights.Listen));
        Assert.False(authorizer.IsAuthorized(null, "orders", SasRights.Listen));
    }

    [Fact]
    public void Token_expiring_exactly_now_is_rejected_and_one_second_later_is_granted_with_that_expiry()
    {
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var validator = new SasTokenValidator(
            SasPolicySet.Parse($$"""{"Policies":[{"Name":"root","Key":"{{key}}","Rights":"Send"}]}"""),
            "127.0.0.1");
        var now = Start.AddHours(1);
        const string audience = "amqp://127.0.0.1/orders";

        var atNow = validator.Validate("servicebus.windows.net:sastoken", audience,
            CreateToken("amqps://127.0.0.1/orders", "root", key, now), now);
        Assert.False(atNow.IsValid);
        Assert.Equal("expired", atNow.Failure);

        var later = now.AddSeconds(1);
        var valid = validator.Validate("servicebus.windows.net:sastoken", audience,
            CreateToken("amqps://127.0.0.1/orders", "root", key, later), now);
        Assert.True(valid.IsValid);
        Assert.Equal(later, valid.Grant!.ExpiresOn);
        Assert.True(valid.Grant.Covers("orders/$deadletterqueue", SasRights.Send, now));
        Assert.False(valid.Grant.Covers("orders", SasRights.Send, later));
    }

    [Fact]
    public void Token_scope_covers_only_the_resource_path_and_its_subentities()
    {
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var validator = new SasTokenValidator(
            SasPolicySet.Parse($$"""{"Policies":[{"Name":"root","Key":"{{key}}","Rights":"Listen"}]}"""),
            "127.0.0.1");
        var now = Start;
        var expires = now.AddMinutes(5);
        var token = CreateToken("amqps://127.0.0.1/orders", "root", key, expires);

        foreach (var audience in new[]
        {
            "amqp://127.0.0.1/orders", "amqp://127.0.0.1/ORDERS", "amqp://127.0.0.1/orders/$deadletterqueue"
        })
        {
            Assert.True(validator.Validate("servicebus.windows.net:sastoken", audience, token, now).IsValid, audience);
        }

        foreach (var audience in new[] { "amqp://127.0.0.1/orders2", "amqp://127.0.0.1/order", "amqp://127.0.0.1/" })
        {
            var result = validator.Validate("servicebus.windows.net:sastoken", audience, token, now);
            Assert.False(result.IsValid, audience);
            Assert.Equal("invalid-audience", result.Failure);
        }
    }

    [Fact]
    public void Namespace_resource_token_grants_namespace_scope_and_port_mismatch_is_rejected()
    {
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var validator = new SasTokenValidator(
            SasPolicySet.Parse($$"""{"Policies":[{"Name":"root","Key":"{{key}}","Rights":"Manage"}]}"""),
            "127.0.0.1");
        var now = Start;
        var expires = now.AddMinutes(5);

        var namespaceToken = validator.Validate("servicebus.windows.net:sastoken", "amqp://127.0.0.1/any/entity",
            CreateToken("amqps://127.0.0.1/", "root", key, expires), now);
        Assert.True(namespaceToken.IsValid);
        Assert.True(namespaceToken.Grant!.Covers("anything", SasRights.Manage, now));

        var portMismatch = validator.Validate("servicebus.windows.net:sastoken", "amqp://127.0.0.1:5672/orders",
            CreateToken("amqps://127.0.0.1:5671/orders", "root", key, expires), now);
        Assert.False(portMismatch.IsValid);
        Assert.Equal("invalid-audience", portMismatch.Failure);
    }

    [Fact]
    public void Policy_shape_rejects_ambiguous_rights_and_identifiers_with_whitespace()
    {
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"p","Key":"{{key}}","Rights":"Send,,Listen"}]}"""));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"p","Key":"{{key}}","Rights":""}]}"""));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"p","Key":"{{key}}","Rights":[]}]}"""));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"my policy","Key":"{{key}}","Rights":"Send"}]}"""));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"p","Key":"bad key","Rights":"Send"}]}"""));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            """{"Policies":[{"Name":"p","Key":"","Rights":"Send"}]}"""));

        var policies = SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"p","Key":"{{key}}","Rights":" listen , SEND "}]}""");
        Assert.True(policies.TryGetPolicy("p", out var policy));
        Assert.Equal(SasRights.Listen | SasRights.Send, policy.Rights);
    }

    [Fact]
    public void Policy_names_are_matched_case_sensitively_for_token_key_names()
    {
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var validator = new SasTokenValidator(
            SasPolicySet.Parse($$"""{"Policies":[{"Name":"Root","Key":"{{key}}","Rights":"Send"}]}"""),
            "127.0.0.1");
        var now = Start;
        var expires = now.AddMinutes(5);

        Assert.True(validator.Validate("servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders",
            CreateToken("amqps://127.0.0.1/orders", "Root", key, expires), now).IsValid);

        var lowercase = validator.Validate("servicebus.windows.net:sastoken", "amqp://127.0.0.1/orders",
            CreateToken("amqps://127.0.0.1/orders", "root", key, expires), now);
        Assert.False(lowercase.IsValid);
        Assert.Equal("unknown-policy", lowercase.Failure);
    }

    // Authorization is keyed by connection identity only. The Amqp constructor would dial a socket, so allocate
    // an identity without starting a transport.
    private static Connection NewConnection() =>
        (Connection)RuntimeHelpers.GetUninitializedObject(typeof(Connection));

    private static string CreateToken(string resource, string keyName, string key, DateTimeOffset expires)
    {
        var encodedResource = WebUtility.UrlEncode(resource);
        var expiry = expires.ToUnixTimeSeconds().ToString(System.Globalization.CultureInfo.InvariantCulture);
        using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(key));
        var signature = Convert.ToBase64String(hmac.ComputeHash(Encoding.UTF8.GetBytes($"{encodedResource}\n{expiry}")));
        return $"SharedAccessSignature sr={encodedResource}&sig={WebUtility.UrlEncode(signature)}&se={expiry}&skn={WebUtility.UrlEncode(keyName)}";
    }
}
