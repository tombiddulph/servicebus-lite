using System.Security.Cryptography;
using System.Text;

#if ASPIRE_HOSTING
namespace Aspire.Hosting.Internal;
#else
namespace ServiceBusLite.Management.Local;
#endif

/// <summary>Deterministic identity of a host-process Aspire resource.</summary>
#if ASPIRE_HOSTING
internal
#else
public
#endif
static class AspireManagementIdentity
{
    public const string IdentityEnvironmentVariable = "SERVICEBUSLITE_ASPIRE_MANAGEMENT_IDENTITY";

    public static string Create(
        string appHostDirectory,
        string resourceName
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(appHostDirectory);
        ArgumentException.ThrowIfNullOrWhiteSpace(resourceName);
        if (resourceName.Contains('\0'))
        {
            throw new ArgumentException("Invalid resource name.", nameof(resourceName));
        }

        var path = Path.TrimEndingDirectorySeparator(Path.GetFullPath(appHostDirectory));
        var bytes = SHA256.HashData(Encoding.UTF8.GetBytes($"{path}\0{resourceName}"));
        return Convert.ToHexStringLower(bytes);
    }
}
