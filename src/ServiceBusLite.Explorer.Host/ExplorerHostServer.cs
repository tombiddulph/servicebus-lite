using System.Net;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Explorer.Host;

public sealed record ExplorerHostOptions
{
    public int Port { get; init; }
    public string? HttpsCertificatePath { get; init; }
    public string? UiOrigin { get; init; }
    public bool Enabled { get; init; } = true;
    public bool MappedPorts { get; init; }
    public string? AdminAlias { get; init; }
    public LocalManagementClientOptions? LocalManagement { get; init; }

    /// <summary>Maximum time to wait for an unavailable local management endpoint. Zero disables retries.</summary>
    public TimeSpan ManagementStartupTimeout { get; init; }
}

/// <summary>
/// Standalone managed host for the offline Blazor Explorer. It has no reference to the broker
/// implementation; all data and commands pass through the authenticated local management IPC channel.
/// </summary>
public sealed class ExplorerHostServer : IAsyncDisposable
{
    public const string CertificateError =
        "Set SERVICEBUSLITE_EXPLORER_HTTPS_PEM to a readable, currently valid PEM certificate with its private key.";

    private readonly WebApplication _app;
    private readonly X509Certificate2? _certificate;

    private ExplorerHostServer(
        WebApplication app,
        Uri endpoint,
        LocalManagementCapabilities capabilities,
        X509Certificate2? certificate
    )
    {
        _app = app;
        Endpoint = endpoint;
        Capabilities = capabilities;
        _certificate = certificate;
    }

    public Uri Endpoint { get; }
    public int Port => Endpoint.Port;
    public LocalManagementCapabilities Capabilities { get; }

    public Task WaitForShutdownAsync() => _app.WaitForShutdownAsync();

    public static async Task<ExplorerHostServer> StartAsync(
        ExplorerHostOptions? options = null,
        CancellationToken cancellationToken = default
    )
    {
        options ??= new ExplorerHostOptions();
        LocalManagementChannel.ValidateInstance(options.LocalManagement?.Instance);
        if (options.Port is < 0 or > 65535)
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "Port must be between 0 and 65535."
            );
        }
        if (
            options.ManagementStartupTimeout < TimeSpan.Zero
            || options.ManagementStartupTimeout > TimeSpan.FromMinutes(5)
        )
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                "ManagementStartupTimeout must be between zero and five minutes."
            );
        }

        var scheme = options.HttpsCertificatePath is null ? "http" : "https";
        if (options.UiOrigin is not null && !ExplorerHosting.ValidOrigin(options.UiOrigin, scheme))
        {
            throw new InvalidOperationException(
                $"Set SERVICEBUSLITE_EXPLORER_ORIGIN to {scheme}://localhost:<port> or {scheme}://127.0.0.1:<port>."
            );
        }

        X509Certificate2? certificate = null;
        if (options.HttpsCertificatePath is not null)
        {
            try
            {
                certificate = X509Certificate2.CreateFromPemFile(options.HttpsCertificatePath);
            }
            catch (Exception ex)
                when (ex
                        is IOException
                            or UnauthorizedAccessException
                            or ArgumentException
                            or System.Security.Cryptography.CryptographicException
                            or NotSupportedException
                )
            {
                throw new InvalidOperationException(CertificateError, ex);
            }

            var now = DateTime.UtcNow;
            if (
                now < certificate.NotBefore.ToUniversalTime()
                || now > certificate.NotAfter.ToUniversalTime()
            )
            {
                certificate.Dispose();
                throw new InvalidOperationException(CertificateError);
            }
        }

        var capabilities = LocalManagementCapabilities.None;
        if (options.Enabled)
        {
            try
            {
                await using var probe = await ConnectForStartupAsync(options, cancellationToken)
                    .ConfigureAwait(false);
                capabilities = probe.Capabilities;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                certificate?.Dispose();
                throw;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                certificate?.Dispose();
                throw new InvalidOperationException(
                    $"Cannot connect to local management instance '{options.LocalManagement?.Instance ?? "default"}'. "
                        + "Ensure the matching broker is running with local management enabled and compatible versions are installed. "
                        + ex.Message,
                    ex
                );
            }
        }

        WebApplication? app = null;
        try
        {
            var builder = WebApplication.CreateSlimBuilder(
                new WebApplicationOptions
                {
                    ApplicationName = typeof(ExplorerHostServer).Assembly.GetName().Name,
                    ContentRootPath = AppContext.BaseDirectory,
                }
            );
            // Never pick up additional listeners or configuration from the environment.
            builder.Configuration.Sources.Clear();
            // Hosting diagnostics include the SignalR connection token in request URLs.
            builder.Logging.AddFilter("Microsoft.AspNetCore.Hosting.Diagnostics", LogLevel.Warning);
            builder.AddExplorer(capabilities, options.LocalManagement);
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Limits.MaxRequestBodySize = 256 * 1024;
                kestrel.Listen(
                    options.MappedPorts ? IPAddress.Any : IPAddress.Loopback,
                    options.Port,
                    listen =>
                    {
                        if (certificate is not null)
                        {
                            listen.UseHttps(certificate);
                        }
                    }
                );
            });
            app = builder.Build();
            app.UseExplorerBoundary(
                options.MappedPorts,
                options.Enabled,
                options.AdminAlias,
                options.UiOrigin
            );
            if (options.Enabled)
            {
                app.MapExplorer(capabilities);
            }

            app.UseRouting();
            app.MapGet("/health", async (HttpContext context) =>
            {
                var ready = false;
                try
                {
                    var reader = context.RequestServices.GetRequiredService<IManagementReader>();
                    ready = (
                        await reader.GetBrokerAsync(context.RequestAborted).ConfigureAwait(false)
                    ).Ready;
                }
                catch (OperationCanceledException)
                    when (context.RequestAborted.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    ready = false;
                }

                context.Response.StatusCode = ready
                    ? StatusCodes.Status200OK
                    : StatusCodes.Status503ServiceUnavailable;
                context.Response.ContentType = "application/json";
                context.Response.Headers.CacheControl = "no-store";
                await context
                    .Response.WriteAsync(
                        ready ? """{"ready":true}""" : """{"ready":false}""",
                        context.RequestAborted
                    )
                    .ConfigureAwait(false);
            });
            await app.StartAsync(cancellationToken).ConfigureAwait(false);
            var addresses = app
                .Services.GetRequiredService<IServer>()
                .Features.Get<IServerAddressesFeature>()!
                .Addresses;
            var endpoint = new Uri(
                addresses.Single(address =>
                    address.StartsWith(scheme + "://", StringComparison.Ordinal)
                )
            );
            return new ExplorerHostServer(app, endpoint, capabilities, certificate);
        }
        catch
        {
            try
            {
                if (app is not null)
                {
                    await app.DisposeAsync().ConfigureAwait(false);
                }
            }
            finally
            {
                certificate?.Dispose();
            }

            throw;
        }
    }

    private static async Task<LocalManagementClient> ConnectForStartupAsync(
        ExplorerHostOptions options,
        CancellationToken cancellationToken
    )
    {
        if (options.ManagementStartupTimeout == TimeSpan.Zero)
        {
            return await LocalManagementClient
                .ConnectAsync(options.LocalManagement, cancellationToken)
                .ConfigureAwait(false);
        }

        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(options.ManagementStartupTimeout);
        Exception? lastError = null;
        try
        {
            while (true)
            {
                try
                {
                    return await LocalManagementClient
                        .ConnectAsync(options.LocalManagement, deadline.Token)
                        .ConfigureAwait(false);
                }
                catch (LocalChannelException ex)
                    when (ex.Error is LocalChannelError.Unavailable or LocalChannelError.Busy)
                {
                    lastError = ex;
                    await Task.Delay(TimeSpan.FromMilliseconds(250), deadline.Token)
                        .ConfigureAwait(false);
                }
            }
        }
        catch (OperationCanceledException)
            when (!cancellationToken.IsCancellationRequested && deadline.IsCancellationRequested)
        {
            throw new TimeoutException(
                "Timed out waiting for the local management endpoint.",
                lastError
            );
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _app.DisposeAsync().ConfigureAwait(false);
        }
        finally
        {
            _certificate?.Dispose();
        }
    }
}
