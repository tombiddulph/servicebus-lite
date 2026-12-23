
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace ServiceBusLite.Security;
public sealed class LocalSecurityOptions : IDisposable
{
    internal LocalSecurityOptions(SasPolicySet? policies, string? sasNamespaceHost, X509Certificate2? tlsCertificate)
    {
        Policies = policies;
        SasNamespaceHost = sasNamespaceHost;
        TlsCertificate = tlsCertificate;
    }

    internal SasPolicySet? Policies { get; }
    internal string? SasNamespaceHost { get; }
    internal X509Certificate2? TlsCertificate { get; }
    internal SyntheticIdentity? Identity { get; init; }

    public void Dispose() => TlsCertificate?.Dispose();
}

internal static class LocalSecurityLoader
{
    internal const string TlsCertificatePathVariable = "SERVICEBUSLITE_TLS_CERT_PATH";
    internal const string TlsKeyPathVariable = "SERVICEBUSLITE_TLS_KEY_PATH";
    internal const string TlsKeyPasswordVariable = "SERVICEBUSLITE_TLS_KEY_PASSWORD";
    internal const string SasPoliciesPathVariable = "SERVICEBUSLITE_SAS_POLICIES_PATH";
    internal const string SasNamespaceHostVariable = "SERVICEBUSLITE_SAS_NAMESPACE_HOST";

    internal static LocalSecurityOptions? Load(Func<string, string?> getEnvironmentVariable)
    {
        ArgumentNullException.ThrowIfNull(getEnvironmentVariable);

        var certificatePath = getEnvironmentVariable(TlsCertificatePathVariable);
        var keyPath = getEnvironmentVariable(TlsKeyPathVariable);
        var keyPassword = getEnvironmentVariable(TlsKeyPasswordVariable);
        var policiesPath = getEnvironmentVariable(SasPoliciesPathVariable);
        var namespaceHost = getEnvironmentVariable(SasNamespaceHostVariable);
        var identity = SyntheticIdentity.Load(getEnvironmentVariable);
        if (identity is not null && (string.IsNullOrWhiteSpace(certificatePath) ||
            policiesPath is not null || namespaceHost is not null))
        {
            throw new LocalSecurityConfigurationException(
                "Synthetic identity requires SERVICEBUSLITE_TLS_CERT_PATH and cannot be combined with SAS settings.");
        }

        var anyTlsSetting = certificatePath is not null || keyPath is not null || keyPassword is not null;
        var anySasSetting = policiesPath is not null || namespaceHost is not null;
        if (!anyTlsSetting && !anySasSetting)
        {
            return null;
        }

        if (!anyTlsSetting)
        {
            var source = policiesPath is not null ? SasPoliciesPathVariable : SasNamespaceHostVariable;
            throw new LocalSecurityConfigurationException(
                $"SAS policy validation via {source} requires TLS. Set {TlsCertificatePathVariable} to a PEM certificate with a private key.");
        }

        if (string.IsNullOrWhiteSpace(certificatePath))
        {
            if (keyPath is not null)
            {
                throw new LocalSecurityConfigurationException(
                    $"{TlsKeyPathVariable} requires {TlsCertificatePathVariable}. Set {TlsCertificatePathVariable} to a readable PEM certificate file.");
            }

            if (keyPassword is not null)
            {
                throw new LocalSecurityConfigurationException(
                    $"{TlsKeyPasswordVariable} requires {TlsCertificatePathVariable}. Set {TlsCertificatePathVariable} to a readable PEM certificate file.");
            }

            throw new LocalSecurityConfigurationException(
                $"Set {TlsCertificatePathVariable} to a readable PEM certificate file.");
        }
        if (keyPath is not null && string.IsNullOrWhiteSpace(keyPath))
        {
            throw new LocalSecurityConfigurationException(
                $"Set {TlsKeyPathVariable} to a readable PEM private key file or unset it.");
        }

        if (keyPassword is not null && keyPassword.Length == 0)
        {
            throw new LocalSecurityConfigurationException(
                $"Set {TlsKeyPasswordVariable} to the private key password or unset it.");
        }

        if (policiesPath is not null && string.IsNullOrWhiteSpace(policiesPath))
        {
            throw new LocalSecurityConfigurationException(
                $"Set {SasPoliciesPathVariable} to a readable SAS policy JSON file or unset it.");
        }

        if (namespaceHost is not null && string.IsNullOrWhiteSpace(namespaceHost))
        {
            throw new LocalSecurityConfigurationException(
                $"Set {SasNamespaceHostVariable} to the expected local namespace hostname.");
        }

        if (namespaceHost is not null && !IsValidHostName(namespaceHost))
        {
            throw new LocalSecurityConfigurationException(
                $"Set {SasNamespaceHostVariable} to a hostname or IP address without a scheme, port or path.");
        }

        if (policiesPath is null && namespaceHost is not null)
        {
            throw new LocalSecurityConfigurationException(
                $"{SasNamespaceHostVariable} requires {SasPoliciesPathVariable} and TLS. Set {SasPoliciesPathVariable} or unset {SasNamespaceHostVariable}.");
        }

        if (policiesPath is not null && namespaceHost is null)
        {
            throw new LocalSecurityConfigurationException(
                $"{SasPoliciesPathVariable} requires {SasNamespaceHostVariable}. Set {SasNamespaceHostVariable} to the expected local namespace hostname.");
        }

        X509Certificate2? certificate = null;
        try
        {
            certificate = LoadCertificate(certificatePath, keyPath, keyPassword);
            if (!certificate.HasPrivateKey)
            {
                throw new LocalSecurityConfigurationException(
                    $"{TlsCertificatePathVariable} must contain a certificate with a private key, either in the same PEM file or in {TlsKeyPathVariable}.");
            }

            var now = DateTimeOffset.UtcNow;
            if (now < new DateTimeOffset(certificate.NotBefore.ToUniversalTime()) ||
                now > new DateTimeOffset(certificate.NotAfter.ToUniversalTime()))
            {
                throw new LocalSecurityConfigurationException(
                    $"{TlsCertificatePathVariable} must contain a certificate that is currently valid.");
            }

            SasPolicySet? policies = null;
            if (policiesPath is not null)
            {
                string json;
                try
                {
                    json = File.ReadAllText(policiesPath);
                }
                catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
                {
                    throw new LocalSecurityConfigurationException(
                        $"Set {SasPoliciesPathVariable} to a readable SAS policy JSON file.");
                }

                try
                {
                    policies = SasPolicySet.Parse(json);
                }
                catch (LocalSecurityConfigurationException ex)
                {
                    throw new LocalSecurityConfigurationException(
                        $"Invalid SAS policy configuration in {SasPoliciesPathVariable}: {ex.Message}");
                }
            }

            return new LocalSecurityOptions(policies, namespaceHost, certificate) { Identity = identity };
        }
        catch
        {
            certificate?.Dispose();
            throw;
        }
    }

    private static bool IsValidHostName(string value)
    {
        if (value.Any(char.IsWhiteSpace) || value.IndexOfAny(['/', '\\', '@', '?', '#']) >= 0)
        {
            return false;
        }

        var kind = Uri.CheckHostName(value);
        return kind is UriHostNameType.Dns or UriHostNameType.IPv4 or UriHostNameType.IPv6;
    }

    private static X509Certificate2 LoadCertificate(string certificatePath, string? keyPath, string? keyPassword)
    {
        try
        {
            if (keyPassword is not null)
            {
                return X509Certificate2.CreateFromEncryptedPemFile(certificatePath, keyPassword, keyPath ?? certificatePath);
            }

            return X509Certificate2.CreateFromPemFile(certificatePath, keyPath ?? certificatePath);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or CryptographicException or ArgumentException or NotSupportedException)
        {
            throw new LocalSecurityConfigurationException(
                $"TLS certificate or private key could not be loaded. Use PEM files and check {TlsCertificatePathVariable}, {TlsKeyPathVariable} and {TlsKeyPasswordVariable}.");
        }
    }
}
