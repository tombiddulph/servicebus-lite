
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace ServiceBusLite.Security;
[Flags]
internal enum SasRights
{
    None = 0,
    Send = 1,
    Listen = 2,
    Manage = 4
}

internal sealed record SasPolicy(string Name, string Key, SasRights Rights);

internal sealed class LocalSecurityConfigurationException(string message) : Exception(message);

internal sealed class SasPolicySet
{
    private static readonly JsonDocumentOptions JsonOptions = new()
    {
        CommentHandling = JsonCommentHandling.Skip,
        AllowTrailingCommas = true,
        AllowDuplicateProperties = false
    };

    private static readonly string[] AllowedRootProperties = ["Policies"];
    private static readonly string[] AllowedPolicyProperties = ["Key", "Name", "Rights"];

    private readonly Dictionary<string, SasPolicy> _policies;

    private SasPolicySet(Dictionary<string, SasPolicy> policies) => _policies = policies;

    internal int Count => _policies.Count;

    internal bool TryGetPolicy(string name, out SasPolicy policy) => _policies.TryGetValue(name, out policy!);

    internal static SasPolicySet Parse(string json)
    {
        ArgumentNullException.ThrowIfNull(json);

        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(json, JsonOptions);
        }
        catch (JsonException)
        {
            throw new LocalSecurityConfigurationException("Invalid SAS policy JSON.");
        }

        using (document)
        {
            var root = Object(document.RootElement, "$");
            Only(root, "$", AllowedRootProperties);
            if (!root.TryGetProperty("Policies", out var policiesElement))
            {
                throw Error("$.Policies", "is required");
            }

            if (policiesElement.ValueKind != JsonValueKind.Array)
            {
                throw Error("$.Policies", "must be a JSON array");
            }

            if (policiesElement.GetArrayLength() == 0)
            {
                throw Error("$.Policies", "must contain at least one policy");
            }

            var policies = new Dictionary<string, SasPolicy>(StringComparer.Ordinal);
            for (var index = 0; index < policiesElement.GetArrayLength(); index++)
            {
                var path = $"$.Policies[{index}]";
                var element = Object(policiesElement[index], path);
                Only(element, path, AllowedPolicyProperties);

                var name = RequiredString(element, "Name", path);
                var key = RequiredString(element, "Key", path);
                if (name.Any(char.IsWhiteSpace) || name.Any(char.IsControl))
                {
                    throw Error($"{path}.Name", "must not contain whitespace or control characters");
                }

                if (key.Any(char.IsWhiteSpace) || key.Any(char.IsControl))
                {
                    throw Error($"{path}.Key", "must not contain whitespace or control characters");
                }

                if (!element.TryGetProperty("Rights", out var rightsElement))
                {
                    throw Error($"{path}.Rights", "is required");
                }

                var rights = Rights(rightsElement, $"{path}.Rights");
                if (!policies.TryAdd(name, new SasPolicy(name, key, rights)))
                {
                    throw Error($"{path}.Name", "must be unique");
                }
            }

            return new SasPolicySet(policies);
        }
    }

    private static SasRights Rights(JsonElement element, string path)
    {
        var values = new List<string>();
        if (element.ValueKind == JsonValueKind.Array)
        {
            for (var index = 0; index < element.GetArrayLength(); index++)
            {
                var item = element[index];
                if (item.ValueKind != JsonValueKind.String)
                {
                    throw Error($"{path}[{index}]", "must be a string");
                }

                values.Add(item.GetString()!);
            }
        }
        else if (element.ValueKind == JsonValueKind.String)
        {
            values.AddRange(element.GetString()!.Split(','));
        }
        else
        {
            throw Error(path, "must be a string or array of strings");
        }

        var rights = SasRights.None;
        foreach (var raw in values)
        {
            var value = raw.Trim();
            if (value.Equals("Send", StringComparison.OrdinalIgnoreCase))
            {
                rights |= SasRights.Send;
            }
            else if (value.Equals("Listen", StringComparison.OrdinalIgnoreCase))
            {
                rights |= SasRights.Listen;
            }
            else if (value.Equals("Manage", StringComparison.OrdinalIgnoreCase))
            {
                rights |= SasRights.Manage;
            }
            else
            {
                throw Error(path, "contains an unsupported right; use Send, Listen or Manage");
            }
        }

        if (rights == SasRights.None)
        {
            throw Error(path, "must grant at least one of Send, Listen or Manage");
        }

        return rights;
    }

    private static string RequiredString(JsonElement obj, string name, string path)
    {
        if (!obj.TryGetProperty(name, out var element) || element.ValueKind != JsonValueKind.String)
        {
            throw Error($"{path}.{name}", "must be a non-empty string");
        }

        var value = element.GetString()!;
        if (string.IsNullOrWhiteSpace(value))
        {
            throw Error($"{path}.{name}", "must be a non-empty string");
        }

        return value;
    }

    private static void Only(JsonElement obj, string path, string[] allowed)
    {
        foreach (var property in obj.EnumerateObject())
        {
            if (!allowed.Contains(property.Name, StringComparer.Ordinal))
            {
                throw Error($"{path}.{property.Name}", "is not supported");
            }
        }
    }

    private static JsonElement Object(JsonElement element, string path)
    {
        if (element.ValueKind != JsonValueKind.Object)
        {
            throw Error(path, "must be a JSON object");
        }

        return element;
    }

    private static LocalSecurityConfigurationException Error(string path, string message) =>
        new($"{message} (at {path})");
}

internal sealed record SasGrant(string ScopePath, SasRights Rights, DateTimeOffset ExpiresOn)
{
    internal bool Covers(string address, SasRights required, DateTimeOffset now)
    {
        if (ExpiresOn <= now || (Rights & required) != required)
        {
            return false;
        }

        var target = SasTokenValidator.NormalizePath(address);
        if (ScopePath.Length == 0)
        {
            return true;
        }

        return target.Equals(ScopePath, StringComparison.OrdinalIgnoreCase) ||
            (target.Length > ScopePath.Length &&
             target.StartsWith(ScopePath, StringComparison.OrdinalIgnoreCase) &&
             target[ScopePath.Length] == '/');
    }
}

internal sealed record SasTokenValidation(bool IsValid, SasGrant? Grant, string Failure)
{
    internal static SasTokenValidation Valid(SasGrant grant) => new(true, grant, string.Empty);
    internal static SasTokenValidation Invalid(string failure) => new(false, null, failure);
}

internal sealed class SasTokenValidator
{
    private const string TokenPrefix = "SharedAccessSignature ";
    private const string SasTokenType = "servicebus.windows.net:sastoken";
    private readonly SasPolicySet _policies;
    private readonly string _expectedNamespaceHost;

    internal SasTokenValidator(SasPolicySet policies, string expectedNamespaceHost)
    {
        ArgumentNullException.ThrowIfNull(policies);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedNamespaceHost);
        _policies = policies;
        _expectedNamespaceHost = expectedNamespaceHost;
    }

    internal SasTokenValidation Validate(string? tokenType, string? audience, string? token, DateTimeOffset now)
    {
        if (!string.Equals(tokenType, SasTokenType, StringComparison.Ordinal) ||
            string.IsNullOrEmpty(audience) || string.IsNullOrEmpty(token))
        {
            return SasTokenValidation.Invalid("malformed-request");
        }

        if (!Uri.TryCreate(audience, UriKind.Absolute, out var audienceUri) ||
            !IsSupportedScheme(audienceUri.Scheme) || string.IsNullOrEmpty(audienceUri.Host) ||
            audienceUri.UserInfo.Length != 0 || audienceUri.Query.Length != 0 || audienceUri.Fragment.Length != 0)
        {
            return SasTokenValidation.Invalid("invalid-audience");
        }

        if (!token.StartsWith(TokenPrefix, StringComparison.Ordinal))
        {
            return SasTokenValidation.Invalid("malformed-token");
        }

        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var part in token[TokenPrefix.Length..].Split('&'))
        {
            var separator = part.IndexOf('=');
            if (separator <= 0 || separator == part.Length - 1)
            {
                return SasTokenValidation.Invalid("malformed-token");
            }

            var key = part[..separator];
            if (key is not ("sr" or "sig" or "se" or "skn"))
            {
                return SasTokenValidation.Invalid("malformed-token");
            }

            if (!values.TryAdd(key, part[(separator + 1)..]))
            {
                return SasTokenValidation.Invalid("malformed-token");
            }
        }

        if (!values.TryGetValue("sr", out var rawResource) ||
            !values.TryGetValue("sig", out var rawSignature) ||
            !values.TryGetValue("se", out var rawExpiry) ||
            !values.TryGetValue("skn", out var rawKeyName))
        {
            return SasTokenValidation.Invalid("malformed-token");
        }

        if (rawExpiry.Length == 0 || !rawExpiry.All(char.IsAsciiDigit) ||
            !long.TryParse(rawExpiry, NumberStyles.None, CultureInfo.InvariantCulture, out var expirySeconds))
        {
            return SasTokenValidation.Invalid("malformed-token");
        }

        DateTimeOffset expiresOn;
        try
        {
            expiresOn = DateTimeOffset.FromUnixTimeSeconds(expirySeconds);
        }
        catch (ArgumentOutOfRangeException)
        {
            return SasTokenValidation.Invalid("malformed-token");
        }

        string resource;
        string keyName;
        byte[] signature;
        try
        {
            resource = WebUtility.UrlDecode(rawResource);
            keyName = WebUtility.UrlDecode(rawKeyName);
            signature = Convert.FromBase64String(WebUtility.UrlDecode(rawSignature));
        }
        catch (FormatException)
        {
            return SasTokenValidation.Invalid("malformed-token");
        }

        if (string.IsNullOrEmpty(resource) || string.IsNullOrEmpty(keyName) ||
            signature.Length != HMACSHA256.HashSizeInBytes ||
            !Uri.TryCreate(resource, UriKind.Absolute, out var resourceUri) ||
            !IsSupportedScheme(resourceUri.Scheme) || string.IsNullOrEmpty(resourceUri.Host) ||
            resourceUri.UserInfo.Length != 0 || resourceUri.Query.Length != 0 || resourceUri.Fragment.Length != 0)
        {
            return SasTokenValidation.Invalid("malformed-token");
        }

        if (!_policies.TryGetPolicy(keyName, out var policy))
        {
            return SasTokenValidation.Invalid("unknown-policy");
        }

        var expected = HMACSHA256.HashData(
            Encoding.UTF8.GetBytes(policy.Key),
            Encoding.UTF8.GetBytes($"{rawResource}\n{rawExpiry}"));
        if (!CryptographicOperations.FixedTimeEquals(expected, signature))
        {
            return SasTokenValidation.Invalid("invalid-signature");
        }

        if (expiresOn <= now)
        {
            return SasTokenValidation.Invalid("expired");
        }

        if (!SameAuthority(resourceUri, audienceUri) ||
            !resourceUri.Host.Equals(_expectedNamespaceHost, StringComparison.OrdinalIgnoreCase) ||
            !audienceUri.Host.Equals(_expectedNamespaceHost, StringComparison.OrdinalIgnoreCase))
        {
            return SasTokenValidation.Invalid("invalid-audience");
        }

        var scopePath = NormalizePath(resourceUri.AbsolutePath);
        var audiencePath = NormalizePath(audienceUri.AbsolutePath);
        if (!PathCovers(scopePath, audiencePath))
        {
            return SasTokenValidation.Invalid("invalid-audience");
        }

        return SasTokenValidation.Valid(new SasGrant(scopePath, policy.Rights, expiresOn));
    }

    internal static string NormalizePath(string path) => Uri.UnescapeDataString(path).Trim('/');

    private static bool PathCovers(string scope, string target)
    {
        if (scope.Length == 0)
        {
            return true;
        }

        return target.Equals(scope, StringComparison.OrdinalIgnoreCase) ||
            (target.Length > scope.Length &&
             target.StartsWith(scope, StringComparison.OrdinalIgnoreCase) &&
             target[scope.Length] == '/');
    }

    private static bool SameAuthority(Uri resource, Uri audience) =>
        resource.Host.Equals(audience.Host, StringComparison.OrdinalIgnoreCase) &&
        (resource.Port < 0 || audience.Port < 0 || resource.Port == audience.Port);

    private static bool IsSupportedScheme(string scheme) =>
        scheme.Equals("amqp", StringComparison.OrdinalIgnoreCase) ||
        scheme.Equals("amqps", StringComparison.OrdinalIgnoreCase) ||
        scheme.Equals("sb", StringComparison.OrdinalIgnoreCase);
}
