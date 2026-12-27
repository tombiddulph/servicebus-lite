using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ModelContextProtocol.Server;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;

namespace ServiceBusLite.Mcp;

internal sealed record DiagnosticError(string Code, string Message);

[McpServerToolType]
internal sealed partial class DiagnosticTools(ManagementConnection connection)
{
    internal const int MaxResultBytes = 32 * 1024;
    private const int CursorAllowanceBytes = 1024;
    private const string BriefText = "See structuredContent for the result.";

    private const string UnavailableMessage =
        "The local management endpoint is unavailable. Start the broker with "
        + "SERVICEBUSLITE_LOCAL_MANAGEMENT_ENABLED=true and try again.";

    private static readonly JsonSerializerOptions JsonOptions = CreateJsonOptions();
    private static readonly JsonSerializerOptions MeasureWebOptions = new(
        JsonSerializerDefaults.Web
    );
    private readonly AsyncLocal<long?> _operationGeneration = new();

    public async Task<CallToolResult> RunAsync(
        Func<LocalManagementClient, CancellationToken, Task<object>> action,
        CancellationToken cancellationToken
    )
    {
        ArgumentNullException.ThrowIfNull(action);
        object result;
        try
        {
            result = await connection
                .ExecuteAsync(
                    async (client, token) =>
                    {
                        var previous = _operationGeneration.Value;
                        _operationGeneration.Value = connection.Generation;
                        try
                        {
                            return await action(client, token).ConfigureAwait(false);
                        }
                        finally
                        {
                            _operationGeneration.Value = previous;
                        }
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return ErrorResult(ex);
        }

        return SuccessResult(result);
    }

    public string? Resume(string scope, string? cursor) =>
        connection.ResumeCursor(scope, cursor, _operationGeneration.Value);

    public string? Continue(string scope, string? position) =>
        connection.ContinueCursor(scope, position, _operationGeneration.Value);

    public static bool Fits(object result)
    {
        try
        {
            var element = ToElement(result);
            var full = new CallToolResult
            {
                Content = [new TextContentBlock { Text = element.GetRawText() }],
                StructuredContent = element,
            };
            return Measure(full) + CursorAllowanceBytes <= MaxResultBytes;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return false;
        }
    }

    public static int PageSize(int limit) =>
        limit is >= 1 and <= 50
            ? limit
            : throw new ArgumentOutOfRangeException(
                nameof(limit),
                "The limit must be between 1 and 50."
            );

    internal static CallToolResult SuccessResult(object result)
    {
        JsonElement element;
        try
        {
            element = ToElement(result);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            return ErrorCore("internal_error", "The result could not be serialized safely.");
        }

        var json = element.GetRawText();
        var full = new CallToolResult
        {
            Content = [new TextContentBlock { Text = json }],
            StructuredContent = element,
        };
        if (Measure(full) <= MaxResultBytes)
        {
            return full;
        }

        var brief = new CallToolResult
        {
            Content = [new TextContentBlock { Text = BriefText }],
            StructuredContent = element,
        };
        if (Measure(brief) <= MaxResultBytes)
        {
            return brief;
        }

        return ErrorCore(
            "too_large",
            "The result exceeds the 32 KiB response limit. Request fewer or smaller items."
        );
    }

    internal static CallToolResult ErrorResult(Exception exception) =>
        DescribeException(exception) switch
        {
            var (code, message) => ErrorCore(code, message),
        };

    private static CallToolResult ErrorCore(string code, string message)
    {
        var element = JsonSerializer.SerializeToElement(
            new DiagnosticError(code, message),
            JsonOptions
        );
        return new CallToolResult
        {
            IsError = true,
            Content = [new TextContentBlock { Text = element.GetRawText() }],
        };
    }

    private static (string Code, string Message) DescribeException(Exception exception) =>
        exception switch
        {
            TraceSnapshotExpiredException => (
                "trace_snapshot_expired",
                "The broker restarted or retained trace history expired. Start a new trace."
            ),
            StaleCursorException => (
                "stale_cursor",
                "The cursor is stale or does not belong to this request."
            ),
            ArgumentException => ("invalid_input", "The request input is invalid."),
            ManagementException { Error: ManagementError.InvalidRequest } => (
                "invalid_input",
                "The request input is invalid."
            ),
            ManagementException { Error: ManagementError.NotFound } => (
                "not_found",
                "The requested entity or message was not found."
            ),
            ManagementException { Error: ManagementError.StaleTarget } => (
                "stale_reference",
                "The target entity or reference is stale."
            ),
            ManagementException { Error: ManagementError.Busy } => (
                "busy",
                "The local management endpoint is busy. Try again later."
            ),
            ManagementException
            {
                Error: ManagementError.Unavailable or ManagementError.Uncertain
            } => ("unavailable", UnavailableMessage),
            LocalChannelException { Error: LocalChannelError.Unauthorized } => (
                "unavailable",
                "The local management endpoint rejected the local connection."
            ),
            LocalChannelException { Error: LocalChannelError.VersionMismatch } => (
                "unsupported",
                "The local management endpoint uses an unsupported protocol version."
            ),
            LocalChannelException { Error: LocalChannelError.Busy } => (
                "busy",
                "The local management endpoint is busy. Try again later."
            ),
            LocalChannelException { Error: LocalChannelError.FrameTooLarge } => (
                "too_large",
                "The local management request or response exceeded the supported size."
            ),
            LocalChannelException { Error: LocalChannelError.UnsupportedOperation } => (
                "unsupported",
                "The requested operation is unsupported by the local management endpoint."
            ),
            LocalChannelException { Error: LocalChannelError.Timeout } => (
                "deadline",
                "The local management request exceeded the five-second deadline and timed out."
            ),
            LocalChannelException { Error: LocalChannelError.Unavailable } => (
                "unavailable",
                UnavailableMessage
            ),
            LocalChannelException { Error: LocalChannelError.ProtocolError } => (
                "unavailable",
                "The local management endpoint returned an invalid response."
            ),
            LocalChannelException => ("unavailable", UnavailableMessage),
            NotSupportedException => (
                "unsupported",
                "The requested operation is unsupported because the broker does not advertise the capability."
            ),
            TimeoutException => (
                "deadline",
                "The local management request exceeded the five-second deadline and timed out."
            ),
            ManagementException => ("unavailable", "The local management request failed."),
            IOException or ObjectDisposedException => ("unavailable", UnavailableMessage),
            _ => ("internal_error", "The request failed."),
        };

    private static JsonElement ToElement(object? result)
    {
        if (result is null)
        {
            return JsonSerializer.SerializeToElement<object?>(null, JsonOptions);
        }

        return JsonSerializer.SerializeToElement(result, result.GetType(), JsonOptions);
    }

    private static int Measure(CallToolResult result)
    {
        // Measure every compact serializer shape callers may use; the widest one must fit.
        var sdk = JsonSerializer
            .SerializeToUtf8Bytes(
                result,
                McpJsonUtilities.DefaultOptions.GetTypeInfo<CallToolResult>()
            )
            .Length;
        var defaultShape = JsonSerializer.SerializeToUtf8Bytes(result).Length;
        var web = JsonSerializer.SerializeToUtf8Bytes(result, MeasureWebOptions).Length;
        return Math.Max(sdk, Math.Max(defaultShape, web));
    }

    private static JsonSerializerOptions CreateJsonOptions() =>
        new(JsonSerializerDefaults.Web)
        {
            Converters =
            {
                new JsonStringEnumConverter(allowIntegerValues: false),
                new UtcDateTimeOffsetConverter(),
                new UtcDateTimeConverter(),
            },
        };

    private sealed class UtcDateTimeOffsetConverter : JsonConverter<DateTimeOffset>
    {
        public override DateTimeOffset Read(
            ref Utf8JsonReader reader,
            Type typeToConvert,
            JsonSerializerOptions options
        ) => reader.GetDateTimeOffset();

        public override void Write(
            Utf8JsonWriter writer,
            DateTimeOffset value,
            JsonSerializerOptions options
        ) => writer.WriteStringValue(value.UtcDateTime.ToString("O", CultureInfo.InvariantCulture));
    }

    private sealed class UtcDateTimeConverter : JsonConverter<DateTime>
    {
        public override DateTime Read(
            ref Utf8JsonReader reader,
            Type typeToConvert,
            JsonSerializerOptions options
        ) => reader.GetDateTime();

        public override void Write(
            Utf8JsonWriter writer,
            DateTime value,
            JsonSerializerOptions options
        )
        {
            var utc = value.Kind switch
            {
                DateTimeKind.Utc => value,
                DateTimeKind.Unspecified => DateTime.SpecifyKind(value, DateTimeKind.Utc),
                _ => value.ToUniversalTime(),
            };
            writer.WriteStringValue(utc.ToString("O", CultureInfo.InvariantCulture));
        }
    }
}
