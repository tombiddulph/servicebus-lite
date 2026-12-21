namespace ServiceBusLite.Management;

public interface IConfigurationPreview
{
    const int MaxBytes = 1024 * 1024;

    IReadOnlyList<ConfigurationTarget> ListDefinitions();
    ConfigurationExport Export(ConfigurationTarget? target = null);
    IReadOnlyList<string> Compare(ReadOnlyMemory<byte> file);
}

/// <summary>A queue or a topic, optionally narrowed to a subscription or rule.</summary>
public sealed record ConfigurationTarget(string Name, bool IsQueue, string? Subscription = null, string? Rule = null);

public sealed record ConfigurationExport(byte[] Json, IReadOnlyList<string> Warnings);
