using System.Text.Json;
using System.Text.Json.Serialization;

namespace ServiceBusLite.Native.Administration;

internal sealed record NativeHealthResponse([property: JsonPropertyName("ready")] bool Ready);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(NativeHealthResponse))]
internal sealed partial class NativeAdministrationJsonContext : JsonSerializerContext;
