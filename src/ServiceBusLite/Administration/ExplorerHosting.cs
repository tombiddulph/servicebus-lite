using System.Collections.Concurrent;
using System.Xml.Linq;
using Microsoft.AspNetCore.DataProtection.KeyManagement;
using Microsoft.AspNetCore.DataProtection.Repositories;
using Microsoft.AspNetCore.Http.Connections;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;

namespace ServiceBusLite.Administration;

internal static class ExplorerHosting
{
    private const string Prefix = "/$explorer";

    public static void AddExplorer(this WebApplicationBuilder builder, IManagementReader reader)
    {
        builder.WebHost.UseStaticWebAssets();
        builder.Services.Configure<KeyManagementOptions>(options => options.XmlRepository = new SessionKeys());
        builder.Services.AddSingleton(reader);
        builder.Services.AddRazorComponents().AddInteractiveServerComponents();
    }

    // Even with an ephemeral provider, ASP.NET warms the default key ring in the user's profile.
    private sealed class SessionKeys : IXmlRepository
    {
        private readonly ConcurrentBag<XElement> _keys = [];
        public IReadOnlyCollection<XElement> GetAllElements() => _keys.Select(key => new XElement(key)).ToArray();
        public void StoreElement(XElement element, string friendlyName) => _keys.Add(new XElement(element));
    }

    public static void MapExplorer(this WebApplication app)
    {
        app.Map(Prefix, branch =>
        {
            branch.UseRouting();
            branch.UseAntiforgery();
            branch.UseEndpoints(routes =>
            {
                routes.MapStaticAssets();
                routes.MapRazorComponents<App>().AddInteractiveServerRenderMode(options =>
                {
                    options.DisableWebSocketCompression = true;
                    options.ConfigureConnection = connection => connection.Transports = HttpTransportType.WebSockets;
                });
            });
        });
    }

    public static void UseAdministrationBoundary(this WebApplication app, bool mappedPorts, bool enabled, string? adminAlias)
    {
        app.Use((context, next) =>
        {
            var request = context.Request;
            var path = request.Path.Value!;
            var explorer = request.Path.StartsWithSegments(Prefix, out var relative);
            if (explorer)
                context.Response.OnStarting(ProtectResponse, context.Response);

            // Peers inside the container network address the SDK listener by service name.
            var sdkAlias = !explorer && mappedPorts && adminAlias is not null &&
                string.Equals(request.Host.Value, $"{adminAlias}:{context.Connection.LocalPort}", StringComparison.OrdinalIgnoreCase) &&
                !request.Headers.ContainsKey("Origin") && !request.Headers.Keys.Any(IsFetchHeader);
            // Kestrel already decoded the path once. Never reinterpret a second encoding as an entity.
            if (path.Contains('%') || path.Contains('\\') || path.Contains("//", StringComparison.Ordinal) ||
                (!sdkAlias && !ValidAuthority(request, mappedPorts)))
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                return Task.CompletedTask;
            }

            if (explorer && !enabled)
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                return Task.CompletedTask;
            }

            var headers = request.Headers;
            var read = HttpMethods.IsGet(request.Method) || HttpMethods.IsHead(request.Method);
            var hasOrigin = headers.ContainsKey("Origin");
            // The same-origin GET for /_blazor/initializers omits Origin. Upgrades must send it.
            var hub = relative == "/_blazor" || relative == "/_blazor/";
            var needsOrigin = explorer && (!read || hub);
            var browserAtomWrite = !explorer && !read &&
                (hasOrigin || headers.Keys.Any(IsFetchHeader));
            if (browserAtomWrite || ((hasOrigin || needsOrigin) && !SameOrigin(request)))
            {
                context.Response.StatusCode = StatusCodes.Status403Forbidden;
                return Task.CompletedTask;
            }

            return next(context);
        });

        static bool IsFetchHeader(string name) => name.StartsWith("Sec-Fetch-", StringComparison.OrdinalIgnoreCase);
    }

    private static bool SameOrigin(HttpRequest request)
    {
        var origin = request.Headers.Origin;
        if (origin.Count != 1)
            return false;

        var host = request.Host;
        var expected = $"{request.Scheme}://{host.Host}";
        var port = host.Port ?? 80;
        return string.Equals(origin[0], $"{expected}:{port}", StringComparison.OrdinalIgnoreCase) ||
            (port == 80 && string.Equals(origin[0], expected, StringComparison.OrdinalIgnoreCase));
    }

    private static bool ValidAuthority(HttpRequest request, bool mappedPorts)
    {
        var authority = request.Host;
        var host = authority.Host;
        if (!host.Equals("localhost", StringComparison.OrdinalIgnoreCase) && host != "127.0.0.1" &&
            !(host == "[::1]" && request.HttpContext.Connection.LocalIpAddress?.AddressFamily == System.Net.Sockets.AddressFamily.InterNetworkV6))
            return false;

        var port = authority.Port ?? 80;
        return port is > 0 and <= 65535 && (mappedPorts || request.HttpContext.Connection.LocalPort == port) &&
            (authority.Value == host || authority.Value == $"{host}:{port}");
    }

    private static Task ProtectResponse(object state)
    {
        var headers = ((HttpResponse)state).Headers;
        headers.CacheControl = "no-store";
        headers.XContentTypeOptions = "nosniff";
        headers.XFrameOptions = "DENY";
        headers.ContentSecurityPolicy = "default-src 'self'; base-uri 'self'; frame-ancestors 'none'; object-src 'none'; form-action 'self'";
        return Task.CompletedTask;
    }
}
