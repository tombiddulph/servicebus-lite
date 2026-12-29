using System.Text;
using System.Text.Json;
using System.Xml;
using Microsoft.Data.Sqlite;
using ServiceBusLite.Broker.Configuration;

namespace ServiceBusLite.Administration;

/// <summary>Reads, validates and applies Config.json updates without disturbing running topology on failure.</summary>
public static class ConfigurationReloader
{
    public static ConfigurationReloadResult ReloadFile(
        string path,
        QueueMetadataStore store,
        Action<string>? warn = null,
        Action<string>? log = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        ArgumentNullException.ThrowIfNull(store);
        try
        {
            string text = File.ReadAllText(path);
            return Apply(text, store, warn, log);
        }
        catch (Exception ex) when (IsRecoverable(ex))
        {
            string message = $"Config.json reload failed; keeping the running topology. {Describe(ex)}";
            warn?.Invoke(message);
            return Failed(message);
        }
    }

    public static async Task<ConfigurationReloadResult> ReloadFileAsync(
        string path,
        QueueMetadataStore store,
        Action<string>? warn = null,
        Action<string>? log = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        ArgumentNullException.ThrowIfNull(store);
        try
        {
            string text = await File.ReadAllTextAsync(path, cancellationToken).ConfigureAwait(false);
            return Apply(text, store, warn, log);
        }
        catch (Exception ex) when (ex is not OperationCanceledException && IsRecoverable(ex))
        {
            string message = $"Config.json reload failed; keeping the running topology. {Describe(ex)}";
            warn?.Invoke(message);
            return Failed(message);
        }
    }

    private static ConfigurationReloadResult Apply(
        string text,
        QueueMetadataStore store,
        Action<string>? warn,
        Action<string>? log)
    {
        BrokerConfiguration config = ConfigJsonParser.Parse(text, store.SqlOptions);
        ConfigurationReloadResult result = store.ApplyConfiguration(config, warn);
        log?.Invoke(result.Summary);
        return result;
    }

    private static bool IsRecoverable(Exception exception) =>
        exception is ConfigurationParseException or FormatException or ArgumentException or InvalidOperationException
            or IOException or UnauthorizedAccessException or DecoderFallbackException or NotSupportedException
            or OverflowException or XmlException or JsonException or SqliteException;

    private static string Describe(Exception exception) => exception switch
    {
        ConfigurationParseException parse => DescribeParse(parse),
        SqliteException => "The broker could not save the configuration to SQLite.",
        FileNotFoundException or DirectoryNotFoundException => "The file was not found.",
        IOException or UnauthorizedAccessException => "The file could not be read.",
        ArgumentException or InvalidOperationException => exception.Message,
        FormatException or OverflowException => "A configuration value is invalid.",
        XmlException => "The configuration contains invalid text.",
        _ => "The configuration could not be loaded."
    };

    private static string DescribeParse(ConfigurationParseException exception)
    {
        string reason = exception.Message switch
        {
            var message when message.StartsWith("Invalid JSON", StringComparison.Ordinal) => "Invalid JSON syntax.",
            var message when message.StartsWith("invalid SQL", StringComparison.Ordinal) => "Invalid SQL filter or action.",
            var message when message.Contains("unsupported property", StringComparison.Ordinal) => "Unsupported property.",
            var message when message.Contains("is required", StringComparison.Ordinal) => "A required property is missing.",
            var message when message.Contains("must be", StringComparison.Ordinal) => "A configuration value is invalid.",
            _ => "Configuration validation failed."
        };
        return $"Invalid Config.json at {exception.Path}: {reason}";
    }

    private static ConfigurationReloadResult Failed(string message) =>
        new(false, [], [], [], [], [message]);
}
