
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace ServiceBusLite.Security;
// A local App Service-style endpoint. No cloud discovery, signing keys or JWTs.
internal sealed class SyntheticIdentity
{
    private readonly byte[] _header;
    private readonly Lock _gate = new();
    private Ticket? _current;
    private Ticket? _previous;
    internal int Port { get; }

    private SyntheticIdentity(int port, string header)
    {
        Port = port;
        _header = Encoding.ASCII.GetBytes(header);
    }

    internal static SyntheticIdentity? Load(Func<string, string?> read)
    {
        var port = read("SERVICEBUSLITE_IDENTITY_PORT");
        var header = read("SERVICEBUSLITE_IDENTITY_HEADER");
        if (port is null && header is null)
        {
            return null;
        }

        if (!ushort.TryParse(port, NumberStyles.None, CultureInfo.InvariantCulture, out var number) || number == 0)
        {
            throw new LocalSecurityConfigurationException("Set SERVICEBUSLITE_IDENTITY_PORT to a port from 1 to 65535.");
        }

        if (header is not { Length: 36 } || !header.StartsWith("sbl-", StringComparison.Ordinal) ||
            !header[4..].All(char.IsAsciiHexDigit))
        {
            throw new LocalSecurityConfigurationException("Set SERVICEBUSLITE_IDENTITY_HEADER to sbl- followed by 32 synthetic hex digits.");
        }

        if (read("SERVICEBUSLITE_CONTAINER_BIND") is { } bind &&
            (!bool.TryParse(bind, out var enabled) || enabled))
        {
            throw new LocalSecurityConfigurationException("Synthetic identity requires SERVICEBUSLITE_CONTAINER_BIND=false or unset.");
        }

        return new SyntheticIdentity(number, header);
    }

    internal async Task<WebApplication> StartAsync()
    {
        var builder = WebApplication.CreateSlimBuilder([]);
        builder.Configuration.Sources.Clear();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(server =>
        {
            server.Listen(IPAddress.Loopback, Port);
            server.Limits.MaxRequestBodySize = 0;
        });
        var app = builder.Build();
        try
        {
            app.Run(HandleAsync);
            await app.StartAsync();
            return app;
        }
        catch
        {
            await app.DisposeAsync();
            throw;
        }
    }

    private Task HandleAsync(HttpContext context)
    {
        var request = context.Request;
        var response = context.Response;
        response.Headers.CacheControl = "no-store";
        if (request.Path.Value != "/identity" || request.Host.Value != $"127.0.0.1:{Port}" ||
            !IPAddress.Loopback.Equals(context.Connection.RemoteIpAddress) ||
            request.Headers.ContainsKey("Origin") || request.Headers.Keys.Any(k => k.StartsWith("Sec-Fetch-", StringComparison.OrdinalIgnoreCase)))
        {
            return Reject(404);
        }

        if (!HttpMethods.IsGet(request.Method))
        {
            return Reject(405);
        }

        if (request.ContentLength > 0 || request.Headers.ContainsKey("Transfer-Encoding"))
        {
            return Reject(400);
        }

        var header = request.Headers["X-IDENTITY-HEADER"];
        if (header.Count != 1 || header[0] is not { } value ||
            !CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(value), _header))
        {
            return Reject(403);
        }

        var query = request.Query;
        if (query.Count != 2 || query["api-version"].ToString() != "2019-08-01" ||
            query["resource"].ToString() is not ("https://servicebus.azure.net" or "https://servicebus.azure.net/"))
        {
            return Reject(400);
        }

        var ticket = Issue(DateTimeOffset.UtcNow);
        return response.WriteAsJsonAsync(new IdentityResponse(
            ticket.Value,
            "Bearer",
            query["resource"].ToString(),
            ticket.Expiry.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture)),
            IdentityJsonContext.Default.IdentityResponse,
            "application/json; charset=utf-8",
            context.RequestAborted);

        Task Reject(int status)
        {
            response.StatusCode = status;
            return Task.CompletedTask;
        }
    }

    // Keep the previous value during early SDK renewal, with bounded per-process state.
    internal sealed record Ticket(string Value, DateTimeOffset Expiry)
    {
        public override string ToString() => "[synthetic identity]";
    }

    internal Ticket Issue(DateTimeOffset now)
    {
        lock (_gate)
        {
            if (_current is null || _current.Expiry <= now.AddMinutes(5))
            {
                _previous = _current;
                var expiry = DateTimeOffset.FromUnixTimeSeconds(now.AddHours(1).ToUnixTimeSeconds());
                _current = new Ticket("sbl-local-" + Convert.ToHexString(RandomNumberGenerator.GetBytes(32)), expiry);
            }
            return _current;
        }
    }

    internal SasTokenValidation Validate(string? type, string? audience, string? token, DateTimeOffset now)
    {
        if (type != "jwt" || !Uri.TryCreate(audience, UriKind.Absolute, out var uri) ||
            uri.Scheme is not ("sb" or "amqps" or "amqp") || uri.Host != "127.0.0.1" ||
            uri.UserInfo.Length != 0 || uri.Query.Length != 0 || uri.Fragment.Length != 0 || token is null)
        {
            return SasTokenValidation.Invalid("invalid-audience");
        }

        lock (_gate)
        {
            var ticket = Matches(_current) ? _current : Matches(_previous) ? _previous : null;
            if (ticket is null)
            {
                return SasTokenValidation.Invalid("invalid-token");
            }

            return SasTokenValidation.Valid(new SasGrant(SasTokenValidator.NormalizePath(uri.AbsolutePath),
                SasRights.Send | SasRights.Listen, ticket.Expiry));
        }

        bool Matches(Ticket? ticket) => ticket is not null && ticket.Expiry > now &&
            CryptographicOperations.FixedTimeEquals(Encoding.UTF8.GetBytes(token), Encoding.ASCII.GetBytes(ticket.Value));
    }
}

internal sealed record IdentityResponse(
    [property: JsonPropertyName("access_token")] string AccessToken,
    [property: JsonPropertyName("token_type")] string TokenType,
    [property: JsonPropertyName("resource")] string Resource,
    [property: JsonPropertyName("expires_on")] string ExpiresOn);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(IdentityResponse))]
internal sealed partial class IdentityJsonContext : JsonSerializerContext;
