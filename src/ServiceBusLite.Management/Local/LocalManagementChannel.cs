using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using ServiceBusLite.Diagnostics;

namespace ServiceBusLite.Management.Local;

/// <summary>Fixed local destination and hard limits for the private management channel.</summary>
public static class LocalManagementChannel
{
    public const int ProtocolVersion = 1;
    public const string PipeName = "ServiceBusLite.Broker.Management.v1";
    public const string InstanceEnvironmentVariable = "SERVICEBUSLITE_LOCAL_MANAGEMENT_INSTANCE";
    public const int DefaultMaxRequestBytes = 2 * 1024 * 1024;
    public const int DefaultMaxResponseBytes = 12 * 1024 * 1024;
    public const int MaximumFrameBytes = 16 * 1024 * 1024;
    public const int DefaultMaxConnections = 64;
    public const int DefaultMaxOwnerLeases = 64;
    public const int DefaultMaxConcurrentRequests = 16;
    public const int MaxHandshakeBytes = 64 * 1024;

    /// <summary>Fixed per-user discovery file containing only the protocol version, server id and local capability.</summary>
    public static string DescriptorPath { get; } = CreateDescriptorPath();

    public static string? ValidateInstance(string? instance)
    {
        if (instance is null)
        {
            return null;
        }

        if (instance.Length is < 1 or > 24 ||
            !char.IsAsciiLetterOrDigit(instance[0]) ||
            !char.IsAsciiLetterOrDigit(instance[^1]))
        {
            throw new ArgumentException(
                "Local management instance must be 1 to 24 ASCII letters, digits, or internal hyphens.",
                nameof(instance));
        }

        foreach (var c in instance)
        {
            if (!char.IsAsciiLetterOrDigit(c) && c != '-')
            {
                throw new ArgumentException(
                    "Local management instance must be 1 to 24 ASCII letters, digits, or internal hyphens.",
                    nameof(instance));
            }
        }

        return instance;
    }

    public static string GetPipeName(string? instance = null) =>
        ValidateInstance(instance) is { } id ? $"sbl.mgmt.v1.{id}" : PipeName;

    public static string GetDescriptorPath(string? instance = null) =>
        ValidateInstance(instance) is { } id
            ? Path.Combine(Path.GetDirectoryName(DescriptorPath)!, $"management-v1.{id}.json")
            : DescriptorPath;

    private static string CreateDescriptorPath()
    {
        var root = Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData);
        if (string.IsNullOrEmpty(root))
        {
            root = Path.Combine(Path.GetTempPath(), "ServiceBusLite-" + Environment.UserName);
        }

        return Path.Combine(root, "ServiceBusLite", "local", "management-v1.json");
    }
}

[Flags]
public enum LocalManagementCapabilities
{
    None = 0,
    Reader = 1 << 0,
    Metrics = 1 << 1,
    Activity = 1 << 2,
    ActivityCapture = 1 << 3,
    ConfigurationPreview = 1 << 4,
    Sender = 1 << 5,
    Redrive = 1 << 6,
    RoutingPreview = 1 << 7,
    Receiver = 1 << 8,
    Removal = 1 << 9,
    EntityManager = 1 << 10,
    RuleManager = 1 << 11,
    Snapshots = 1 << 12,
    FaultInjection = 1 << 13,
    ManualClock = 1 << 14
}

public enum LocalChannelError
{
    Unauthorized,
    VersionMismatch,
    Busy,
    ProtocolError,
    FrameTooLarge,
    UnsupportedOperation,
    Timeout,
    Unavailable
}

public sealed class LocalChannelException(
    LocalChannelError error, string message, Exception? innerException = null) : Exception(message, innerException)
{
    public LocalChannelError Error { get; } = error;
}

/// <summary>Explicitly opt-in server configuration. The channel is not started unless Enabled is true.</summary>
public sealed record LocalManagementServerOptions
{
    public bool Enabled { get; init; }
    public string? Instance { get; init; }
    public string? DiscoveryIdentity { get; init; }
    public IManagementReader? Reader { get; init; }
    public IMessageSender? Sender { get; init; }
    public IRedrive? Redrive { get; init; }
    public IRoutingPreview? RoutingPreview { get; init; }
    public IManagementReceiver? Receiver { get; init; }
    public IMessageRemoval? Removal { get; init; }
    public IEntityManager? EntityManager { get; init; }
    public IRuleManager? RuleManager { get; init; }
    public IActivityReader? ActivityReader { get; init; }
    public IActivityCapture? ActivityCapture { get; init; }
    public IMetricReader? MetricReader { get; init; }
    public IConfigurationPreview? ConfigurationPreview { get; init; }
    public ISnapshotManager? SnapshotManager { get; init; }
    public IFaultManager? FaultManager { get; init; }
    public IBrokerClockManager? ClockManager { get; init; }
    public int MaxConnections { get; init; } = LocalManagementChannel.DefaultMaxConnections;
    public int MaxOwnerLeases { get; init; } = LocalManagementChannel.DefaultMaxOwnerLeases;
    public int MaxConcurrentRequests { get; init; } = LocalManagementChannel.DefaultMaxConcurrentRequests;
    public int MaxRequestBytes { get; init; } = LocalManagementChannel.DefaultMaxRequestBytes;
    public int MaxResponseBytes { get; init; } = LocalManagementChannel.DefaultMaxResponseBytes;
    public TimeSpan IdleTimeout { get; init; } = TimeSpan.FromMinutes(10);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(45);
    public TimeSpan HandshakeTimeout { get; init; } = TimeSpan.FromSeconds(5);
    public TimeProvider TimeProvider { get; init; } = TimeProvider.System;
}

public sealed record LocalManagementClientOptions
{
    public int ProtocolVersion { get; init; } = LocalManagementChannel.ProtocolVersion;
    public string? Instance { get; init; }
    public string? ExpectedDiscoveryIdentity { get; init; }
    /// <summary>Optional out-of-band capability. When null the fixed per-user descriptor is read.</summary>
    public string? Capability { get; init; }
    public TimeSpan ConnectTimeout { get; init; } = TimeSpan.FromSeconds(5);
    public TimeSpan RequestTimeout { get; init; } = TimeSpan.FromSeconds(45);
}

internal sealed record LocalEndpointDescriptor(int ProtocolVersion, Guid ServerId, string Capability);

// Publication identity is private to the Explorer, never part of the HTTP DTO.
internal sealed record LocalMessageDetail(MessageDetail Detail, Guid? PublicationId);

// EntityId is a structured key. Keep the complete identity on the wire.
internal sealed class MetricEntitiesConverter : JsonConverter<IReadOnlyDictionary<EntityId, LocalMetricSample>>
{
    public override IReadOnlyDictionary<EntityId, LocalMetricSample> Read(ref Utf8JsonReader reader,
        Type typeToConvert, JsonSerializerOptions options)
    {
        var entries = JsonSerializer.Deserialize(ref reader, LocalManagementJsonContext.Default.MetricEntries)
            ?? throw new JsonException();
        var result = new Dictionary<EntityId, LocalMetricSample>();
        foreach (var entry in entries)
        {
            if (!result.TryAdd(entry.Key, entry.Value))
            {
                throw new JsonException("Duplicate metric entity.");
            }
        }
        return result;
    }

    public override void Write(Utf8JsonWriter writer, IReadOnlyDictionary<EntityId, LocalMetricSample> value,
        JsonSerializerOptions options) =>
        JsonSerializer.Serialize(writer, [.. value], LocalManagementJsonContext.Default.MetricEntries);
}

/// <summary>Bounded message export returned over the local channel.</summary>
public sealed record LocalManagementExport(byte[] Json, IReadOnlyList<long> StaleSequences);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web,
    Converters = [typeof(MetricEntitiesConverter)],
    RespectNullableAnnotations = true,
    RespectRequiredConstructorParameters = true,
    AllowDuplicateProperties = false,
    UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow,
    UseStringEnumConverter = true,
    NumberHandling = JsonNumberHandling.AllowReadingFromString,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(LocalFrame))]
[JsonSerializable(typeof(LocalEndpointDescriptor))]
[JsonSerializable(typeof(BrokerSummary))]
[JsonSerializable(typeof(EntityQuery))]
[JsonSerializable(typeof(EntityId))]
[JsonSerializable(typeof(EntityPage))]
[JsonSerializable(typeof(MessageCounts))]
[JsonSerializable(typeof(MessageQuery))]
[JsonSerializable(typeof(MessageKey))]
[JsonSerializable(typeof(MessageSummary))]
[JsonSerializable(typeof(MessagePage))]
[JsonSerializable(typeof(MessageDetail))]
[JsonSerializable(typeof(LocalMessageDetail))]
[JsonSerializable(typeof(KeyValuePair<EntityId, LocalMetricSample>[]), TypeInfoPropertyName = "MetricEntries")]
[JsonSerializable(typeof(MessageSearchQuery))]
[JsonSerializable(typeof(MessageSearchPage))]
[JsonSerializable(typeof(LocalMetricsRequest))]
[JsonSerializable(typeof(LocalSearchRequest))]
[JsonSerializable(typeof(LocalExportRequest))]
[JsonSerializable(typeof(LocalExportResponse))]
[JsonSerializable(typeof(LocalMetricSnapshot))]
[JsonSerializable(typeof(LocalMetricSample))]
[JsonSerializable(typeof(ActivityStatus))]
[JsonSerializable(typeof(ActivityQuery))]
[JsonSerializable(typeof(ActivityPage))]
[JsonSerializable(typeof(ConnectionActivity))]
[JsonSerializable(typeof(LocalCapturedBodyRequest))]
[JsonSerializable(typeof(LocalCapturedBodyResponse))]
[JsonSerializable(typeof(LocalSetCaptureRequest))]
[JsonSerializable(typeof(LocalSetBodyCaptureRequest))]
[JsonSerializable(typeof(ConfigurationTarget))]
[JsonSerializable(typeof(ConfigurationExport))]
[JsonSerializable(typeof(LocalConfigurationExportRequest))]
[JsonSerializable(typeof(LocalDefinitionsResponse))]
[JsonSerializable(typeof(LocalCompareRequest))]
[JsonSerializable(typeof(LocalCompareResponse))]
[JsonSerializable(typeof(SendRequest))]
[JsonSerializable(typeof(SendResult))]
[JsonSerializable(typeof(RedriveRequest))]
[JsonSerializable(typeof(RoutingPreview))]
[JsonSerializable(typeof(RoutingPreviewOptions))]
[JsonSerializable(typeof(LocalRoutingPreviewRequest))]
[JsonSerializable(typeof(LocalCancelScheduledRequest))]
[JsonSerializable(typeof(EntityTarget))]
[JsonSerializable(typeof(EntitySnapshot))]
[JsonSerializable(typeof(CreateEntity))]
[JsonSerializable(typeof(UpdateEntity))]
[JsonSerializable(typeof(DeleteEntity))]
[JsonSerializable(typeof(RuleSet))]
[JsonSerializable(typeof(RuleDefinition))]
[JsonSerializable(typeof(RuleTrial))]
[JsonSerializable(typeof(SaveRule))]
[JsonSerializable(typeof(DeleteRule))]
[JsonSerializable(typeof(LocalSimulateRequest))]
[JsonSerializable(typeof(FaultRuleSet))]
[JsonSerializable(typeof(FaultRule))]
[JsonSerializable(typeof(SaveFaultRule))]
[JsonSerializable(typeof(LocalRemoveFaultRuleRequest))]
[JsonSerializable(typeof(ReceiveRequest))]
[JsonSerializable(typeof(ReceiveResult))]
[JsonSerializable(typeof(DeferredRequest))]
[JsonSerializable(typeof(SettlementRequest))]
[JsonSerializable(typeof(LocalSettlementResults))]
[JsonSerializable(typeof(RemovalSelection))]
[JsonSerializable(typeof(ConfirmRemoval))]
[JsonSerializable(typeof(LocalRemovalReview))]
[JsonSerializable(typeof(LocalRemovalOutcome))]
[JsonSerializable(typeof(LocalRedriveReview))]
[JsonSerializable(typeof(LocalRedriveResults))]
[JsonSerializable(typeof(SnapshotInfo))]
[JsonSerializable(typeof(SnapshotRequest))]
[JsonSerializable(typeof(RestoreSnapshotRequest))]
[JsonSerializable(typeof(DeleteSnapshotRequest))]
[JsonSerializable(typeof(IReadOnlyList<SnapshotInfo>), TypeInfoPropertyName = "SnapshotList")]
[JsonSerializable(typeof(BrokerClockStatus))]
[JsonSerializable(typeof(AdvanceBrokerClockRequest))]
[JsonSerializable(typeof(MissingEntitiesSnapshot))]
[JsonSerializable(typeof(MissingEntityReport))]
[JsonSerializable(typeof(MessageTraceQuery))]
[JsonSerializable(typeof(MessageTraceResult))]
[JsonSerializable(typeof(DeadLetterDeliveryQuery))]
[JsonSerializable(typeof(DeadLetterDeliveryHistory))]
[JsonSerializable(typeof(WaitingEntitiesQuery))]
[JsonSerializable(typeof(WaitingEntityItem))]
[JsonSerializable(typeof(WaitingEntitiesPage))]
internal sealed partial class LocalManagementJsonContext : JsonSerializerContext;

internal enum LocalFrameKind
{
    ClientHello,
    ServerHello,
    Request,
    Response,
    Cancel
}

internal sealed record LocalFrame(
    LocalFrameKind Kind,
    int? ProtocolVersion = null,
    string? Capability = null,
    LocalManagementCapabilities? Capabilities = null,
    int? MaxRequestBytes = null,
    int? MaxResponseBytes = null,
    int? MaxConcurrentRequests = null,
    long? Id = null,
    LocalOperation? Operation = null,
    JsonElement? Payload = null,
    bool? Ok = null,
    ManagementError? Error = null,
    LocalChannelError? ChannelError = null,
    string? Message = null);

internal static class LocalEndpointStore
{
    public static string DirectoryPath => Path.GetDirectoryName(LocalManagementChannel.DescriptorPath)!;
    public static string LockPath => GetLockPath();

    public static string GetLockPath(string? instance = null) =>
        LocalManagementChannel.GetDescriptorPath(instance) + ".lock";

    public static void EnsureDirectory()
    {
        Directory.CreateDirectory(DirectoryPath);
        if (!OperatingSystem.IsWindows())
        {
            File.SetUnixFileMode(DirectoryPath,
                UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        }
    }

    public static void Write(LocalEndpointDescriptor descriptor, string? instance = null)
    {
        var descriptorPath = LocalManagementChannel.GetDescriptorPath(instance);
        var bytes = JsonSerializer.SerializeToUtf8Bytes(descriptor,
            LocalManagementJsonContext.Default.LocalEndpointDescriptor);
        var temporary = descriptorPath + "." + Guid.NewGuid().ToString("N") + ".tmp";
        try
        {
            using (var stream = new FileStream(temporary, FileMode.CreateNew, FileAccess.Write, FileShare.None))
            {
                stream.Write(bytes);
                stream.Flush(flushToDisk: true);
            }

            if (!OperatingSystem.IsWindows())
            {
                File.SetUnixFileMode(temporary, UnixFileMode.UserRead | UnixFileMode.UserWrite);
            }

            File.Move(temporary, descriptorPath, overwrite: true);
        }
        finally
        {
            try { File.Delete(temporary); }
            catch (IOException) { }
            catch (UnauthorizedAccessException) { }
        }
    }

    public static LocalEndpointDescriptor Read(string? instance = null)
    {
        var descriptorPath = LocalManagementChannel.GetDescriptorPath(instance);
        byte[] bytes;
        try
        {
            bytes = File.ReadAllBytes(descriptorPath);
            if (bytes.Length > 4096)
            {
                throw new LocalChannelException(LocalChannelError.Unavailable, "The local management descriptor is invalid.");
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
        {
            throw new LocalChannelException(LocalChannelError.Unavailable,
                "The local management endpoint is not available.", ex);
        }

        try
        {
            var descriptor = JsonSerializer.Deserialize(bytes, LocalManagementJsonContext.Default.LocalEndpointDescriptor);
            if (descriptor is null || descriptor.ProtocolVersion <= 0 || descriptor.ServerId == Guid.Empty ||
                string.IsNullOrWhiteSpace(descriptor.Capability) || descriptor.Capability.Length > 256)
            {
                throw new LocalChannelException(LocalChannelError.Unavailable, "The local management descriptor is invalid.");
            }

            return descriptor;
        }
        catch (JsonException)
        {
            throw new LocalChannelException(LocalChannelError.Unavailable, "The local management descriptor is invalid.");
        }
    }

    public static void DeleteIfOwned(Guid serverId, string? instance = null)
    {
        try
        {
            var descriptor = Read(instance);
            if (descriptor.ServerId == serverId)
            {
                File.Delete(LocalManagementChannel.GetDescriptorPath(instance));
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or LocalChannelException)
        {
            // Best effort cleanup only. Never delete a descriptor owned by another live server.
        }
    }

    public static bool CapabilityEquals(string? provided, byte[] expectedHash)
    {
        if (string.IsNullOrEmpty(provided) || provided.Length > 256)
        {
            return false;
        }

        var actualHash = SHA256.HashData(Encoding.UTF8.GetBytes(provided));
        return CryptographicOperations.FixedTimeEquals(actualHash, expectedHash);
    }

    public static string NewCapability()
    {
        var bytes = RandomNumberGenerator.GetBytes(32);
        return Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');
    }
}
