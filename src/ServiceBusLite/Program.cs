using System.Globalization;
using System.Net.Sockets;
using Microsoft.Data.Sqlite;
using ServiceBusLite;
using ServiceBusLite.Administration;
using ServiceBusLite.Broker;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Broker.Filters;
using ServiceBusLite.Security;

int amqpPort, adminPort;
string? httpsCertificatePath;
SqlOptions sqlOptions;
SqliteSynchronousMode sqliteSynchronous;
LocalSecurityOptions? localSecurity;
try
{
    amqpPort = ReadPort("SERVICEBUSLITE_AMQP_PORT", 5672);
    adminPort = ReadPort("SERVICEBUSLITE_ADMIN_PORT", 5300);
    httpsCertificatePath = Environment.GetEnvironmentVariable("SERVICEBUSLITE_ADMIN_HTTPS_PEM");
    sqliteSynchronous = ReadSqliteSynchronous("SERVICEBUSLITE_SQLITE_SYNCHRONOUS");
    if (amqpPort == adminPort)
    {
        return Fail("SERVICEBUSLITE_AMQP_PORT and SERVICEBUSLITE_ADMIN_PORT must be different.");
    }

    sqlOptions = SqlOptions.FromEnvironment(Environment.GetEnvironmentVariable);
    localSecurity = LocalSecurityLoader.Load(Environment.GetEnvironmentVariable);
    if (localSecurity?.Identity is { } identity && (identity.Port == amqpPort || identity.Port == adminPort))
    {
        localSecurity.Dispose();
        return Fail("SERVICEBUSLITE_IDENTITY_PORT must differ from both listener ports.");
    }
}
catch (InvalidOperationException ex)
{
    return Fail(ex.Message);
}
catch (LocalSecurityConfigurationException ex)
{
    return Fail(ex.Message);
}

BrokerConfiguration? config = null;
if (Environment.GetEnvironmentVariable("SERVICEBUSLITE_CONFIG_PATH") is { } configPath)
{
    try
    {
        config = ConfigJsonParser.Parse(await File.ReadAllTextAsync(configPath), sqlOptions);
    }
    catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
    {
        return Fail("Set SERVICEBUSLITE_CONFIG_PATH to an existing, readable Config.json file.");
    }
    catch (ConfigurationParseException)
    {
        return Fail("Invalid configuration. Check the JSON and supported settings in SERVICEBUSLITE_CONFIG_PATH.");
    }
}

using var security = localSecurity;
using var telemetry = Telemetry.StartIfEnabled();
var listenOnAllInterfaces = string.Equals(
    Environment.GetEnvironmentVariable("SERVICEBUSLITE_CONTAINER_BIND"), "true", StringComparison.OrdinalIgnoreCase);
var enableExplorer = !listenOnAllInterfaces;
var adminAlias = Environment.GetEnvironmentVariable("SERVICEBUSLITE_ADMIN_ALIAS");
if (adminAlias is not null && (!listenOnAllInterfaces || Uri.CheckHostName(adminAlias) != UriHostNameType.Dns))
{
    return Fail("SERVICEBUSLITE_ADMIN_ALIAS requires a DNS name and SERVICEBUSLITE_CONTAINER_BIND=true.");
}

if (Environment.GetEnvironmentVariable("SERVICEBUSLITE_UI_ENABLED") is { } ui && !bool.TryParse(ui, out enableExplorer))
{
    return Fail("Set SERVICEBUSLITE_UI_ENABLED to true or false.");
}

var uiOrigin = Environment.GetEnvironmentVariable("SERVICEBUSLITE_UI_ORIGIN");
var scheme = httpsCertificatePath is null ? "http" : "https";
if (uiOrigin is not null && !ExplorerHosting.ValidOrigin(uiOrigin, scheme))
{
    return Fail($"Set SERVICEBUSLITE_UI_ORIGIN to {scheme}://localhost:<port> or {scheme}://127.0.0.1:<port>.");
}

var enablePrometheus = false;
if (Environment.GetEnvironmentVariable("SERVICEBUSLITE_PROMETHEUS_ENABLED") is { } prometheus &&
    !bool.TryParse(prometheus, out enablePrometheus))
{
    return Fail("Set SERVICEBUSLITE_PROMETHEUS_ENABLED to true or false.");
}

if (enableExplorer && listenOnAllInterfaces)
{
    Console.Error.WriteLine("WARNING: Explorer is enabled on all interfaces. Publish the HTTP port on loopback only.");
}

var bindAddress = listenOnAllInterfaces ? "0.0.0.0" : "127.0.0.1";
var databasePath = Environment.GetEnvironmentVariable("SERVICEBUSLITE_METADATA_PATH");
if (databasePath is not null && string.IsNullOrWhiteSpace(databasePath))
{
    return Fail("Set SERVICEBUSLITE_METADATA_PATH to a SQLite file or unset it for in-memory storage.");
}

try
{
    using var store = new QueueMetadataStore(databasePath, sqlOptions, sqliteSynchronous);
    if (config is not null)
    {
        store.SeedQueues(config, Console.Error.WriteLine);
    }
    else
    {
        store.TryAdd(new QueueMetadata("orders",
            """<QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect"/>"""));
    }
    using var host = new AmqpHost(amqpPort, store, listenOnAllInterfaces, security: security);
    await using var identityServer = security?.Identity is { } identity
        ? await identity.StartAsync() : null;
    await using var admin = await QueueAdministrationServer.StartAsync(
        store, port: adminPort, isReady: () => host.IsReady, listenOnAllInterfaces: listenOnAllInterfaces,
        reader: enableExplorer ? host.CreateManagementReader(config is not null) : null, adminAlias: adminAlias, uiOrigin: uiOrigin,
        prometheusEnabled: enablePrometheus, metricsHost: host, httpsCertificatePath: httpsCertificatePath);
    host.Start();
    var storageMode = store.DatabasePath is null ? "in-memory" : "SQLite";
    var adminScheme = httpsCertificatePath is null ? "HTTP" : "HTTPS";
    Console.WriteLine($"AMQP ready on {bindAddress}:{amqpPort}. {adminScheme} administration on {bindAddress}:{adminPort}. Message storage: {storageMode}.");
    if (enableExplorer && !listenOnAllInterfaces)
    {
        Console.WriteLine($"Explorer: {uiOrigin ?? $"{scheme}://127.0.0.1:{adminPort}"}/$explorer/");
    }

    if (security?.Identity is { } localIdentity)
    {
        Console.Error.WriteLine($"Synthetic identity: http://127.0.0.1:{localIdentity.Port}/identity. AMQPS only; administration remains unauthenticated.");
    }
    else if (host.IsSasValidationEnabled)
    {
        Console.Error.WriteLine($"WARNING: SAS policy validation is enabled for AMQP; {adminScheme} administration remains unauthenticated. Use synthetic credentials only.");
    }
    else
    {
        Console.Error.WriteLine("WARNING: development credentials are accepted without validation; use synthetic data only.");
    }

    await admin.WaitForShutdownAsync();
    return 0;
}
catch (InvalidOperationException ex) when (ex.Message == QueueAdministrationServer.CertificateError)
{
    return Fail(ex.Message);
}
catch (SqliteException ex)
{
    return Fail($"SQLite error {ex.SqliteErrorCode}. Set SERVICEBUSLITE_METADATA_PATH to a writable SQLite file in an existing writable directory.");
}
catch (Exception ex) when (ex.GetBaseException() is SocketException)
{
    var extra = security?.Identity is { } identity ? $" and SERVICEBUSLITE_IDENTITY_PORT ({identity.Port})" : "";
    return Fail($"Cannot bind on {bindAddress}. Check that SERVICEBUSLITE_AMQP_PORT ({amqpPort}) and SERVICEBUSLITE_ADMIN_PORT ({adminPort}){extra} are available.");
}

static int ReadPort(string name, int fallback)
{
    var raw = Environment.GetEnvironmentVariable(name);
    if (raw is null)
    {
        return fallback;
    }

    if (!ushort.TryParse(raw, NumberStyles.None, CultureInfo.InvariantCulture, out var port) || port == 0)
    {
        throw new InvalidOperationException($"{name} must be an integer from 1 to 65535.");
    }

    return port;
}

static SqliteSynchronousMode ReadSqliteSynchronous(string name)
{
    var raw = Environment.GetEnvironmentVariable(name);
    if (raw is null)
    {
        return SqliteSynchronousMode.Normal;
    }

    return raw.Trim().ToUpperInvariant() switch
    {
        "NORMAL" => SqliteSynchronousMode.Normal,
        "FULL" => SqliteSynchronousMode.Full,
        _ => throw new InvalidOperationException($"{name} must be NORMAL or FULL.")
    };
}

static int Fail(string message)
{
    Console.Error.WriteLine($"ServiceBusLite: {message}");
    return 1;
}
