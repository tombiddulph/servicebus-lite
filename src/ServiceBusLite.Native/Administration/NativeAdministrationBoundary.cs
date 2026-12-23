using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Primitives;

namespace ServiceBusLite.Native.Administration;

/// <summary>
/// Keeps the browser trust boundary of the managed administration listener without
/// mounting Explorer, Blazor, SignalR or its JSON API. The reserved Explorer prefix
/// always returns 404, while health and SDK Atom routes remain available.
/// </summary>
internal static class NativeAdministrationBoundary
{
    private const string ExplorerPrefix = "/$explorer";

    public static void UseNativeAdministrationBoundary(
        this WebApplication app,
        bool mappedPorts,
        string? adminAlias)
    {
        app.Use((context, next) =>
        {
            HttpRequest request = context.Request;
            string path = request.Path.Value ?? string.Empty;
            bool explorer = request.Path.StartsWithSegments(ExplorerPrefix, out _);
            if (explorer)
            {
                context.Response.OnStarting(ProtectResponse, context.Response);
            }

            // Peers inside the container network address the SDK listener by service name.
            bool sdkAlias = !explorer && mappedPorts && adminAlias is not null &&
                string.Equals(request.Host.Value, $"{adminAlias}:{context.Connection.LocalPort}",
                    StringComparison.OrdinalIgnoreCase) &&
                !request.Headers.ContainsKey("Origin") && !request.Headers.Keys.Any(IsFetchHeader);
            // Kestrel already decoded the path once. Never reinterpret a second encoding as an entity.
            if (path.Contains('%') || path.Contains('\\') || path.Contains("//", StringComparison.Ordinal) ||
                (!sdkAlias && !ValidAuthority(request, mappedPorts)))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return Task.CompletedTask;
            }

            if (explorer)
            {
                // The native broker is headless. Explorer and its JSON API are never exposed.
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                return Task.CompletedTask;
            }

            IHeaderDictionary headers = request.Headers;
            bool read = HttpMethods.IsGet(request.Method) || HttpMethods.IsHead(request.Method);
            bool hasOrigin = headers.ContainsKey("Origin");
            bool browserAtomWrite = !read && (hasOrigin || headers.Keys.Any(IsFetchHeader));
            if (browserAtomWrite || (hasOrigin && !SameOrigin(request)))
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                return Task.CompletedTask;
            }

            return next(context);
        });
    }

    private static bool IsFetchHeader(string name) =>
        name.StartsWith("Sec-Fetch-", StringComparison.OrdinalIgnoreCase);

    private static bool SameOrigin(HttpRequest request)
    {
        StringValues origin = request.Headers.Origin;
        if (origin.Count != 1)
        {
            return false;
        }

        HostString host = request.Host;
        string expected = $"{request.Scheme}://{host.Host}";
        int defaultPort = request.IsHttps ? 443 : 80;
        int port = host.Port ?? defaultPort;
        return string.Equals(origin[0], $"{expected}:{port}", StringComparison.OrdinalIgnoreCase) ||
            (port == defaultPort && string.Equals(origin[0], expected, StringComparison.OrdinalIgnoreCase));
    }

    private static bool ValidAuthority(HttpRequest request, bool mappedPorts)
    {
        HostString authority = request.Host;
        string host = authority.Host;
        if (!host.Equals("localhost", StringComparison.OrdinalIgnoreCase) && host != "127.0.0.1" &&
            !(host == "[::1]" &&
                request.HttpContext.Connection.LocalIpAddress?.AddressFamily ==
                    System.Net.Sockets.AddressFamily.InterNetworkV6))
        {
            return false;
        }

        int port = authority.Port ?? (request.IsHttps ? 443 : 80);
        return port is > 0 and <= 65535 && (mappedPorts || request.HttpContext.Connection.LocalPort == port) &&
            (authority.Value == host || authority.Value == $"{host}:{port}");
    }

    private static Task ProtectResponse(object state)
    {
        IHeaderDictionary headers = ((HttpResponse)state).Headers;
        headers.CacheControl = "no-store";
        headers.XContentTypeOptions = "nosniff";
        headers.XFrameOptions = "DENY";
        headers.ContentSecurityPolicy =
            "default-src 'self'; base-uri 'self'; frame-ancestors 'none'; object-src 'none'; form-action 'self'";
        return Task.CompletedTask;
    }
}
