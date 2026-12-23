using System.Collections.Concurrent;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Sasl;
using ServiceBusLite.Native.Transport;
using Xunit;

namespace ServiceBusLite.Native.Tests;

public sealed class TlsListenerTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);
    private static readonly byte[] AmqpHeader = [0x41, 0x4D, 0x51, 0x50, 0x00, 0x01, 0x00, 0x00];
    private static readonly byte[] SaslHeader = [0x41, 0x4D, 0x51, 0x50, 0x03, 0x01, 0x00, 0x00];

    [Fact]
    public async Task Tls_listener_accepts_tls12_and_tls13_with_synthetic_certificate()
    {
        using var certificate = CreateCertificate();
        using var fixture = new ListenerFixture(certificate);

        foreach (SslProtocols protocol in new[] { SslProtocols.Tls12, SslProtocols.Tls13 })
        {
            using var tcp = await ConnectTcpAsync(fixture.Port);
            using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false);
            using var timeout = new CancellationTokenSource(CallTimeout);
            await ssl.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
            {
                TargetHost = "127.0.0.1",
                EnabledSslProtocols = protocol,
                CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
                RemoteCertificateValidationCallback = (_, presented, _, _) => ValidateCertificate(certificate, presented),
            }, timeout.Token);

            Assert.Equal(protocol, ssl.SslProtocol);
            Assert.NotNull(ssl.RemoteCertificate);
            Assert.True(ValidateCertificate(certificate, ssl.RemoteCertificate));
        }

        Assert.DoesNotContain(fixture.Events, connectionEvent =>
            connectionEvent.Kind == NativeConnectionEventKind.ConnectionOpened);
    }

    [Fact]
    public async Task Tls_listener_accepts_sasl_anonymous_amqp_connection_over_tls()
    {
        using var certificate = CreateCertificate();
        using var fixture = new ListenerFixture(certificate);
        var factory = new AmqpConnectionFactory();
        factory.TlsSettings.CertificateValidationCallback =
            (_, presented, _, _) => ValidateCertificate(certificate, presented);

        var connection = await factory.OpenConnectionAsync(
            new Uri($"amqps://127.0.0.1:{fixture.Port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            CallTimeout);
        try
        {
            var session = connection.CreateSession(new AmqpSessionSettings());
            await session.OpenAsync(CallTimeout);
            await WaitUntilAsync(
                () => fixture.Events.Any(connectionEvent =>
                    connectionEvent.Kind == NativeConnectionEventKind.SessionOpened),
                "session opened over TLS");
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    [Fact]
    public async Task Tls_listener_rejects_plaintext_amqp_and_sasl_headers()
    {
        using var certificate = CreateCertificate();
        using var fixture = new ListenerFixture(certificate);

        foreach (byte[] header in new[] { AmqpHeader, SaslHeader })
        {
            using var tcp = await ConnectTcpAsync(fixture.Port);
            NetworkStream stream = tcp.GetStream();
            await WriteAsync(stream, header);
            byte[] response = new byte[header.Length];
            int read = await TryReadAsync(stream, response, TimeSpan.FromSeconds(2));
            if (read > 0)
            {
                Assert.False(response.AsSpan(0, read).SequenceEqual(header));
            }
        }

        await Task.Delay(100);
        Assert.DoesNotContain(fixture.Events, connectionEvent =>
            connectionEvent.Kind == NativeConnectionEventKind.ConnectionOpened);
    }

    [Fact]
    public async Task Tls_listener_requires_sasl_and_rejects_direct_amqp_over_tls()
    {
        using var certificate = CreateCertificate();
        using var fixture = new ListenerFixture(certificate);
        using var tcp = await ConnectTcpAsync(fixture.Port);
        using var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false);
        using var timeout = new CancellationTokenSource(CallTimeout);
        await ssl.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
        {
            TargetHost = "127.0.0.1",
            EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
            CertificateRevocationCheckMode = X509RevocationMode.NoCheck,
            RemoteCertificateValidationCallback = (_, presented, _, _) => ValidateCertificate(certificate, presented),
        }, timeout.Token);

        await WriteAsync(ssl, AmqpHeader);
        byte[] reply = new byte[AmqpHeader.Length];
        int read = await ReadExactlyAsync(ssl, reply, CallTimeout);
        Assert.Equal(AmqpHeader.Length, read);
        Assert.Equal(AmqpHeader, reply);
        Assert.Equal(0, await TryReadAsync(ssl, new byte[1], CallTimeout));
        await Task.Delay(100);
        Assert.DoesNotContain(fixture.Events, connectionEvent =>
            connectionEvent.Kind == NativeConnectionEventKind.ConnectionOpened);
    }

    [Fact]
    public void Tls_certificate_requires_a_private_key()
    {
        using var certificate = CreateCertificate();
        using var publicOnly = X509Certificate2.CreateFromPem(certificate.ExportCertificatePem());
        var options = new NativeListenerOptions
        {
            Port = FreePort(),
            TlsCertificate = publicOnly,
        };

        var exception = Assert.Throws<ArgumentException>(() =>
            new NativeListener(options, new NativeEntityRegistry(), new NativeListenerHooks()));
        Assert.Contains("private key", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Plaintext_loopback_without_certificate_still_accepts_sasl_anonymous()
    {
        using var fixture = new ListenerFixture(certificate: null);
        var connection = await new AmqpConnectionFactory().OpenConnectionAsync(
            new Uri($"amqp://127.0.0.1:{fixture.Port}"),
            new SaslAnonymousHandler("ANONYMOUS"),
            CallTimeout);
        try
        {
            var session = connection.CreateSession(new AmqpSessionSettings());
            await session.OpenAsync(CallTimeout);
            await WaitUntilAsync(
                () => fixture.Events.Any(connectionEvent =>
                    connectionEvent.Kind == NativeConnectionEventKind.SessionOpened),
                "session opened on plaintext loopback");
        }
        finally
        {
            await CloseConnectionAsync(connection);
        }
    }

    private static X509Certificate2 CreateCertificate()
    {
        using var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        return X509Certificate2.CreateFromPem(certificate.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
    }

    private static bool ValidateCertificate(X509Certificate2 expected, X509Certificate? presented) =>
        presented is not null &&
        presented.GetCertHashString(HashAlgorithmName.SHA256) ==
        expected.GetCertHashString(HashAlgorithmName.SHA256);

    private static async Task<TcpClient> ConnectTcpAsync(int port)
    {
        var tcp = new TcpClient();
        try
        {
            using var cancellation = new CancellationTokenSource(CallTimeout);
            await tcp.ConnectAsync(IPAddress.Loopback, port, cancellation.Token);
            return tcp;
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    private static async Task WriteAsync(Stream stream, byte[] payload)
    {
        using var cancellation = new CancellationTokenSource(CallTimeout);
        await stream.WriteAsync(payload, cancellation.Token);
    }

    private static async Task<int> TryReadAsync(Stream stream, byte[] buffer, TimeSpan timeout)
    {
        using var cancellation = new CancellationTokenSource(timeout);
        try
        {
            return await stream.ReadAsync(buffer, cancellation.Token);
        }
        catch (Exception exception) when (exception is IOException or SocketException or
            OperationCanceledException or AuthenticationException or ObjectDisposedException)
        {
            return -1;
        }
    }

    private static async Task<int> ReadExactlyAsync(Stream stream, byte[] buffer, TimeSpan timeout)
    {
        using var cancellation = new CancellationTokenSource(timeout);
        int total = 0;
        while (total < buffer.Length)
        {
            int read = await stream.ReadAsync(buffer.AsMemory(total), cancellation.Token);
            if (read == 0)
            {
                break;
            }

            total += read;
        }

        return total;
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string message)
    {
        long deadline = Environment.TickCount64 + (long)CallTimeout.TotalMilliseconds;
        while (!condition())
        {
            if (Environment.TickCount64 >= deadline)
            {
                throw new TimeoutException($"Timed out waiting for {message}.");
            }

            await Task.Delay(10);
        }
    }

    private static async Task CloseConnectionAsync(AmqpConnection connection)
    {
        try
        {
            await connection.CloseAsync(TimeSpan.FromSeconds(2));
        }
        catch (Exception)
        {
            try
            {
                connection.Abort();
            }
            catch (Exception)
            {
                // The connection is already closed.
            }
        }
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private sealed class ListenerFixture : IDisposable
    {
        public ListenerFixture(X509Certificate2? certificate)
        {
            Port = FreePort();
            var options = new NativeListenerOptions
            {
                Port = Port,
                ShutdownTimeout = TimeSpan.FromSeconds(2),
                OperationTimeout = CallTimeout,
                TlsCertificate = certificate,
            };
            Listener = new NativeListener(options, new NativeEntityRegistry(), new NativeListenerHooks
            {
                ConnectionEvent = connectionEvent => Events.Enqueue(connectionEvent),
            });
            Listener.Start();
        }

        public int Port { get; }
        public NativeListener Listener { get; }
        public ConcurrentQueue<NativeConnectionEvent> Events { get; } = new();

        public void Dispose() => Listener.Dispose();
    }
}
