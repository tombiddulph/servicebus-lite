using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Amqp;
using Amqp.Framing;
using Amqp.Sasl;
using Amqp.Transactions;
using Amqp.Types;
using Azure.Messaging.ServiceBus;
using ServiceBusLite.Broker.Configuration;
using ServiceBusLite.Security;
using Xunit;

namespace ServiceBusLite.Conformance;

public sealed class LocalSecurityTests
{
    private static readonly TimeSpan CallTimeout = TimeSpan.FromSeconds(10);

    [Fact]
    public void Sas_policy_parser_validates_shape_without_echoing_keys()
    {
        var secret = "synthetic-secret-key-value-123";
        var exception = Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"send-only","Key":"{{secret}}","Rights":["Bogus"]}]}"""));
        Assert.DoesNotContain(secret, exception.Message, StringComparison.Ordinal);

        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            """{"Policies":[]}"""));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"dup","Key":"{{secret}}","Rights":["Send"]},{"Name":"dup","Key":"{{secret}}","Rights":["Listen"]}]}"""));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"p","Key":"{{secret}}","Rights":["Send"],"Unknown":true}]}"""));
        Assert.Throws<LocalSecurityConfigurationException>(() => SasPolicySet.Parse("not json"));

        var policies = SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"root","Key":"{{secret}}","Rights":"Manage, Send, Listen"}]}""");
        Assert.Equal(1, policies.Count);
        Assert.True(policies.TryGetPolicy("root", out var policy));
        Assert.Equal(SasRights.Send | SasRights.Listen | SasRights.Manage, policy.Rights);
    }

    [Fact]
    public void Sas_token_validation_accepts_a_valid_synthetic_token_and_rejects_invalid_forms()
    {
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var policies = SasPolicySet.Parse(
            $$"""{"Policies":[{"Name":"root","Key":"{{key}}","Rights":["Send","Listen","Manage"]}]}""");
        var validator = new SasTokenValidator(policies, "127.0.0.1");
        var now = DateTimeOffset.UtcNow;
        const string audience = "amqp://127.0.0.1/orders";
        var token = CreateToken("amqps://127.0.0.1/", "root", key, now.AddMinutes(5));

        var valid = validator.Validate("servicebus.windows.net:sastoken", audience, token, now);
        Assert.True(valid.IsValid);
        Assert.NotNull(valid.Grant);
        Assert.True(valid.Grant.Rights.HasFlag(SasRights.Send));
        Assert.True(valid.Grant.Covers("/ORDERS", SasRights.Send, now));
        Assert.True(valid.Grant.Covers("/ORDERS/$DEADLETTERQUEUE", SasRights.Listen, now));
        Assert.False(valid.Grant.Covers("/ORDERS", SasRights.Manage, now.AddMinutes(10)));

        Assert.False(validator.Validate("jwt", audience, token, now).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", audience, token, now.AddMinutes(6)).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", audience, "not-a-token", now).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", audience, token.Replace("sig=", "sig=AAAA", StringComparison.Ordinal), now).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", audience,
            CreateToken("amqps://127.0.0.1/", "missing", key, now.AddMinutes(5)), now).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", audience,
            CreateToken("amqps://127.0.0.1/", "root", "wrong-key", now.AddMinutes(5)), now).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", audience,
            CreateToken("amqps://127.0.0.1/", "root", key, now.AddMinutes(-1)), now).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", audience,
            CreateToken("amqps://other.invalid/", "root", key, now.AddMinutes(5)), now).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", audience,
            CreateToken("amqps://127.0.0.1/other", "root", key, now.AddMinutes(5)), now).IsValid);
        Assert.False(validator.Validate("servicebus.windows.net:sastoken", "amqp://other.invalid/orders",
            CreateToken("amqps://other.invalid/", "root", key, now.AddMinutes(5)), now).IsValid);
    }

    [Fact]
    public void Sas_environment_configuration_fails_closed_without_logging_secrets()
    {
        Assert.Null(LocalSecurityLoader.Load(_ => null));

        var secretPath = "secret-policy.json";
        var missingTls = Assert.Throws<LocalSecurityConfigurationException>(() => LocalSecurityLoader.Load(name =>
            name == LocalSecurityLoader.SasPoliciesPathVariable ? secretPath : null));
        Assert.Contains(LocalSecurityLoader.TlsCertificatePathVariable, missingTls.Message);
        Assert.DoesNotContain(secretPath, missingTls.Message, StringComparison.Ordinal);

        var keyOnly = Assert.Throws<LocalSecurityConfigurationException>(() => LocalSecurityLoader.Load(name =>
            name == LocalSecurityLoader.TlsKeyPathVariable ? "secret.key" : null));
        Assert.Contains(LocalSecurityLoader.TlsCertificatePathVariable, keyOnly.Message);
        Assert.DoesNotContain("secret.key", keyOnly.Message, StringComparison.Ordinal);

        var directory = Directory.CreateTempSubdirectory("sbl-security-");
        try
        {
            var certPath = Path.Combine(directory.FullName, "cert.pem");
            var keyPath = Path.Combine(directory.FullName, "key.pem");
            var policyPath = Path.Combine(directory.FullName, "policies.json");
            var secret = "synthetic-secret-policy-key";
            using (var key = RSA.Create(2048))
            {
                var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
                using var certificate = request.CreateSelfSigned(
                    DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
                File.WriteAllText(certPath, certificate.ExportCertificatePem());
                File.WriteAllText(keyPath, key.ExportPkcs8PrivateKeyPem());
            }
            File.WriteAllText(policyPath,
                $$"""{"Policies":[{"Name":"root","Key":"{{secret}}","Rights":["Send"]}]}""");

            var missingHost = Assert.Throws<LocalSecurityConfigurationException>(() => LocalSecurityLoader.Load(name => name switch
            {
                LocalSecurityLoader.TlsCertificatePathVariable => certPath,
                LocalSecurityLoader.TlsKeyPathVariable => keyPath,
                LocalSecurityLoader.SasPoliciesPathVariable => policyPath,
                _ => null
            }));
            Assert.Contains(LocalSecurityLoader.SasNamespaceHostVariable, missingHost.Message);

            var hostOnly = Assert.Throws<LocalSecurityConfigurationException>(() => LocalSecurityLoader.Load(name => name switch
            {
                LocalSecurityLoader.TlsCertificatePathVariable => certPath,
                LocalSecurityLoader.TlsKeyPathVariable => keyPath,
                LocalSecurityLoader.SasNamespaceHostVariable => "127.0.0.1",
                _ => null
            }));
            Assert.Contains(LocalSecurityLoader.SasPoliciesPathVariable, hostOnly.Message);

            var invalidHost = Assert.Throws<LocalSecurityConfigurationException>(() => LocalSecurityLoader.Load(name => name switch
            {
                LocalSecurityLoader.TlsCertificatePathVariable => certPath,
                LocalSecurityLoader.TlsKeyPathVariable => keyPath,
                LocalSecurityLoader.SasPoliciesPathVariable => policyPath,
                LocalSecurityLoader.SasNamespaceHostVariable => "https://127.0.0.1:5672",
                _ => null
            }));
            Assert.Contains(LocalSecurityLoader.SasNamespaceHostVariable, invalidHost.Message);

            using (var loaded = LocalSecurityLoader.Load(name => name switch
            {
                LocalSecurityLoader.TlsCertificatePathVariable => certPath,
                LocalSecurityLoader.TlsKeyPathVariable => keyPath,
                LocalSecurityLoader.SasPoliciesPathVariable => policyPath,
                LocalSecurityLoader.SasNamespaceHostVariable => "LOCALHOST",
                _ => null
            }))
            {
                Assert.NotNull(loaded);
                Assert.NotNull(loaded.Policies);
                Assert.Equal("LOCALHOST", loaded.SasNamespaceHost);
                Assert.NotNull(loaded.TlsCertificate);
                Assert.True(loaded.TlsCertificate.HasPrivateKey);
            }

            var certOnlyPath = Path.Combine(directory.FullName, "cert-only.pem");
            File.WriteAllText(certOnlyPath, File.ReadAllText(certPath));
            var noKey = Assert.Throws<LocalSecurityConfigurationException>(() => LocalSecurityLoader.Load(name => name switch
            {
                LocalSecurityLoader.TlsCertificatePathVariable => certOnlyPath,
                _ => null
            }));
            Assert.Contains(LocalSecurityLoader.TlsCertificatePathVariable, noKey.Message);

            File.WriteAllText(policyPath,
                $$"""{"Policies":[{"Name":"root","Key":"{{secret}}","Rights":["Bogus"]}]}""");
            var invalid = Assert.Throws<LocalSecurityConfigurationException>(() => LocalSecurityLoader.Load(name => name switch
            {
                LocalSecurityLoader.TlsCertificatePathVariable => certPath,
                LocalSecurityLoader.TlsKeyPathVariable => keyPath,
                LocalSecurityLoader.SasPoliciesPathVariable => policyPath,
                LocalSecurityLoader.SasNamespaceHostVariable => "127.0.0.1",
                _ => null
            }));
            Assert.Contains(LocalSecurityLoader.SasPoliciesPathVariable, invalid.Message);
            Assert.DoesNotContain(secret, invalid.Message, StringComparison.Ordinal);
        }
        finally
        {
            directory.Delete(recursive: true);
        }
    }

    [Fact]
    public async Task Session_receiver_can_renew_and_store_state_without_manage_rights()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var security = CreateSecurity(key, "Send,Listen");
        using var store = new ServiceBusLite.Administration.QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"orders","Properties":{"RequiresSession":true}}
            ]}]}}
            """), _ => { });
        var port = FreePort();
        using var host = new AmqpHost(port, store, security: security);
        host.Start();
        await using var client = CreateTlsClient(port, "root", key, security.TlsCertificate!);
        await using var sender = client.CreateSender("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("item") { SessionId = "order" }, ct);
        await using var receiver = await client.AcceptSessionAsync("orders", "order", cancellationToken: ct);
        var item = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(item);
        await receiver.RenewSessionLockAsync(ct);
        await receiver.SetSessionStateAsync(new BinaryData("received"), ct);
        Assert.Equal("received", (await receiver.GetSessionStateAsync(ct))?.ToString());
        await receiver.CompleteMessageAsync(item, ct);
    }

    [Fact]
    public async Task Authenticated_connection_can_commit_and_rollback_transactional_sends()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var security = CreateSecurity(key, "Send,Listen");
        var port = FreePort();
        using var host = new AmqpHost(port, security: security);
        host.Start();
        await using var client = CreateTlsClient(port, "root", key, security.TlsCertificate!);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");

        foreach (var body in new[] { "rollback", "commit" })
        {
            using var scope = new System.Transactions.TransactionScope(
                System.Transactions.TransactionScopeAsyncFlowOption.Enabled);
            await sender.SendMessageAsync(new ServiceBusMessage(body), timeout.Token);
            if (body == "commit")
            {
                scope.Complete();
            }
        }

        var received = await receiver.ReceiveMessageAsync(CallTimeout, timeout.Token);
        Assert.NotNull(received);
        Assert.Equal("commit", received.Body.ToString());
        await receiver.CompleteMessageAsync(received, timeout.Token);
    }

    [Fact]
    public async Task Optional_tls_listener_accepts_valid_sas_policy_sdk_operations_and_rejects_plaintext()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = timeout.Token;
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var security = CreateSecurity(key, "Manage,Send,Listen");
        var port = FreePort();
        using var host = new AmqpHost(port, security: security);
        Assert.True(host.IsTls);
        Assert.True(host.IsSasValidationEnabled);
        host.Start();

        await using var client = CreateTlsClient(port, "root", key, security.TlsCertificate!);
        await using var sender = client.CreateSender("orders");
        await using var receiver = client.CreateReceiver("orders");
        await sender.SendMessageAsync(new ServiceBusMessage("tls-sas"), ct);
        var message = await receiver.ReceiveMessageAsync(CallTimeout, ct);
        Assert.NotNull(message);
        Assert.Equal("tls-sas", message.Body.ToString());
        await receiver.CompleteMessageAsync(message, ct);

        var scheduled = await sender.ScheduleMessageAsync(
            new ServiceBusMessage("scheduled"), DateTimeOffset.UtcNow.AddMinutes(5), ct);
        await sender.CancelScheduledMessageAsync(scheduled, ct);

        // A plaintext AMQP header must not be served as an AMQP connection on the TLS listener.
        using var plaintext = new TcpClient();
        await plaintext.ConnectAsync(IPAddress.Loopback, port, ct);
        using var stream = plaintext.GetStream();
        byte[] header = [(byte)'A', (byte)'M', (byte)'Q', (byte)'P', 3, 1, 0, 0];
        await stream.WriteAsync(header, ct);
        var received = new byte[header.Length];
        using var readTimeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        readTimeout.CancelAfter(TimeSpan.FromSeconds(3));
        try
        {
            var count = await stream.ReadAsync(received, readTimeout.Token);
            Assert.False(count == header.Length && received.AsSpan(0, count).SequenceEqual(header));
        }
        catch (Exception ex) when (ex is IOException or OperationCanceledException or SocketException)
        {
        }

        var rawFactory = CreateAnonymousTlsFactory(security.TlsCertificate!);
        var connection = await rawFactory.CreateAsync(new Address($"amqps://127.0.0.1:{port}"), ct);
        try
        {
            var session = new Session(connection);
            var noTokenSender = new SenderLink(session, "no-token-sender", "orders");
            using var noTokenMessage = new Message("no-token");
            var error = await Assert.ThrowsAsync<AmqpException>(() =>
                noTokenSender.SendAsync(noTokenMessage, CallTimeout));
            Assert.Equal("amqp:unauthorized-access", error.Error.Condition.ToString());
        }
        finally
        {
            await connection.CloseAsync(CallTimeout);
        }
    }


    [Fact]
    public async Task Cbs_put_token_success_returns_accepted_disposition()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = timeout.Token;
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var security = CreateSecurity(key, "Send");
        var port = FreePort();
        using var host = new AmqpHost(port, security: security);
        host.Start();

        var factory = CreateAnonymousTlsFactory(security.TlsCertificate!);
        var connection = await factory.CreateAsync(new Address($"amqps://127.0.0.1:{port}"), ct);
        try
        {
            var session = new Session(connection);
            var sender = new SenderLink(session, "cbs-put-token", "$cbs");
            var outcome = new TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously);
            var token = CreateToken("amqps://127.0.0.1/", "root", key, DateTimeOffset.UtcNow.AddMinutes(5));
            using var message = new Message(token)
            {
                Properties = new Properties(),
                ApplicationProperties = new ApplicationProperties
                {
                    ["operation"] = "put-token",
                    ["type"] = "servicebus.windows.net:sastoken",
                    ["name"] = "amqp://127.0.0.1/orders"
                }
            };
            sender.Send(message, (_, _, state, _) => outcome.TrySetResult(state), null);
            var result = await outcome.Task.WaitAsync(CallTimeout, ct);
            Assert.IsType<Accepted>(result);
        }
        finally
        {
            await connection.CloseAsync(CallTimeout);
        }
    }

    [Fact]
    public async Task Denied_management_response_preserves_typed_message_id()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = timeout.Token;
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var security = CreateSecurity(key, "Send");
        var port = FreePort();
        using var host = new AmqpHost(port, security: security);
        host.Start();

        var factory = CreateAnonymousTlsFactory(security.TlsCertificate!);
        var connection = await factory.CreateAsync(new Address($"amqps://127.0.0.1:{port}"), ct);
        try
        {
            var session = new Session(connection);
            var responseLink = new ReceiverLink(session, "management-response", new Attach
            {
                Source = new Source { Address = "orders/$management" },
                Target = new Target { Address = "reply-typed" }
            }, null);
            responseLink.SetCredit(1, autoRestore: false);
            var requestLink = new SenderLink(session, "management-request", "orders/$management");
            var request = new Message(new Map())
            {
                Properties = new Properties { ReplyTo = "reply-typed" },
                ApplicationProperties = new ApplicationProperties
                {
                    ["operation"] = "com.microsoft:peek-message"
                }
            };
            request.Properties.SetMessageId((ulong)42);
            await requestLink.SendAsync(request, CallTimeout);
            var response = await responseLink.ReceiveAsync(CallTimeout);
            Assert.NotNull(response);
            Assert.Equal((ulong)42, response.Properties!.GetCorrelationId());
            Assert.Equal(401, response.ApplicationProperties["statusCode"]);
        }
        finally
        {
            await connection.CloseAsync(CallTimeout);
        }
    }

    [Fact]
    public async Task Sas_policy_rejects_invalid_tokens_with_unauthorized()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var security = CreateSecurity(key, "Manage,Send,Listen");
        var port = FreePort();
        using var host = new AmqpHost(port, security: security);
        host.Start();

        await AssertUnauthorizedAsync(CreateTlsClient(port, "root", "wrong-key", security.TlsCertificate!), "orders");
        await AssertUnauthorizedAsync(CreateTlsClient(port, "missing", key, security.TlsCertificate!), "orders");
        await AssertUnauthorizedAsync(CreateTlsClient(port, "root", key, security.TlsCertificate!, hostname: "localhost"), "orders");

        var now = DateTimeOffset.UtcNow;
        var valid = CreateToken("amqps://127.0.0.1/", "root", key, now.AddMinutes(5));
        await AssertUnauthorizedAsync(CreateTokenClient(port, valid.Replace("sig=", "sig=AAAA", StringComparison.Ordinal), security.TlsCertificate!), "orders");
        await AssertUnauthorizedAsync(CreateTokenClient(port, CreateToken("amqps://127.0.0.1/", "root", key, now.AddMinutes(-1)), security.TlsCertificate!), "orders");
        await AssertUnauthorizedAsync(CreateTokenClient(port, CreateToken("amqps://other.invalid/", "root", key, now.AddMinutes(5)), security.TlsCertificate!), "orders");
    }

    [Fact]
    public async Task Sas_policy_rights_are_enforced_for_send_and_listen()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var sendKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var listenKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var policies = SasPolicySet.Parse($$"""
            {"Policies":[
              {"Name":"sender","Key":"{{sendKey}}","Rights":["Send"]},
              {"Name":"listener","Key":"{{listenKey}}","Rights":["Listen"]}
            ]}
            """);
        using var security = new LocalSecurityOptions(policies, "127.0.0.1", CreateCertificate());
        var port = FreePort();
        using var host = new AmqpHost(port, security: security);
        host.Start();

        await using (var senderClient = CreateTlsClient(port, "sender", sendKey, security.TlsCertificate!))
        {
            await using var sender = senderClient.CreateSender("orders");
            await using var deniedReceiver = senderClient.CreateReceiver("orders");
            await sender.SendMessageAsync(new ServiceBusMessage("send-only"), ct);
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                deniedReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct));
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                deniedReceiver.PeekMessageAsync(cancellationToken: ct));
        }

        await using (var listenerClient = CreateTlsClient(port, "listener", listenKey, security.TlsCertificate!))
        {
            await using var receiver = listenerClient.CreateReceiver("orders");
            var message = await receiver.ReceiveMessageAsync(CallTimeout, ct);
            Assert.NotNull(message);
            Assert.Equal("send-only", message.Body.ToString());
            await receiver.CompleteMessageAsync(message, ct);

            await using var deniedSender = listenerClient.CreateSender("orders");
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                deniedSender.SendMessageAsync(new ServiceBusMessage("listen-only"), ct));
        }
    }


    [Fact]
    public async Task Sas_policy_denies_unauthorized_queue_and_topic_links()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var sendKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var listenKey = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var policies = SasPolicySet.Parse($$"""
            {"Policies":[
              {"Name":"sender","Key":"{{sendKey}}","Rights":["Send"]},
              {"Name":"listener","Key":"{{listenKey}}","Rights":["Listen"]}
            ]}
            """);
        using var security = new LocalSecurityOptions(policies, "127.0.0.1", CreateCertificate());
        var port = FreePort();
        using var host = new AmqpHost(port, security: security);
        host.AddTopic(ConfigJsonParser.Parse("""
            {"UserConfig":{"Namespaces":[{"Name":"local","Topics":[{"Name":"events",
              "Subscriptions":[{"Name":"sub"}]}]}]}}
            """).Topics.Single());
        host.Start();

        await using (var listenerClient = CreateTlsClient(port, "listener", listenKey, security.TlsCertificate!))
        {
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            {
                await using var sender = listenerClient.CreateSender("orders");
                await sender.SendMessageAsync(new ServiceBusMessage("denied queue send"), ct);
            });
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            {
                await using var sender = listenerClient.CreateSender("events");
                await sender.SendMessageAsync(new ServiceBusMessage("denied topic send"), ct);
            });
        }

        await using (var senderClient = CreateTlsClient(port, "sender", sendKey, security.TlsCertificate!))
        {
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            {
                await using var receiver = senderClient.CreateReceiver("orders");
                await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct);
            });
            await Assert.ThrowsAsync<UnauthorizedAccessException>(async () =>
            {
                await using var receiver = senderClient.CreateReceiver("events", "sub");
                await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(2), ct);
            });
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Outstanding_deliveries_require_current_listen_on_the_same_connection(bool identitySession)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        var identity = identitySession ? SyntheticIdentity.Load(name => name switch
        {
            "SERVICEBUSLITE_IDENTITY_PORT" => "5301",
            "SERVICEBUSLITE_IDENTITY_HEADER" => "sbl-0123456789abcdef0123456789abcdef",
            _ => null
        }) : null;
        using var security = identity is null ? CreateSecurity(key, "Send,Listen")
            : new LocalSecurityOptions(null, null, CreateCertificate()) { Identity = identity };
        using var store = new ServiceBusLite.Administration.QueueMetadataStore();
        store.SeedQueues(ConfigJsonParser.Parse($$$"""
            {"UserConfig":{"Namespaces":[{"Name":"local","Queues":[
              {"Name":"orders","Properties":{"RequiresSession":{{{(identitySession ? "true" : "false")}}} }}
            ]}]}}
            """), _ => Assert.Fail("Unexpected warning."));
        var port = FreePort();
        var clock = new ControllableTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        using var host = new AmqpHost(port, store, security: security, timeProvider: clock);
        host.Start();
        var connection = await CreateAnonymousTlsFactory(security.TlsCertificate!).CreateAsync(
            new Address($"amqps://127.0.0.1:{port}"), timeout.Token);
        try
        {
            var session = new Session(connection);
            var cbs = new SenderLink(session, "token", "$cbs");
            Task<ReceiverLink> ReceiverAsync(string group, int credit, TaskCompletionSource<Error>? closed = null)
            {
                var source = new Source { Address = "orders" };
                if (identitySession)
                {
                    source.FilterSet = new Map { [new Symbol("com.microsoft:session-filter")] = group };
                }

                return AttachReceiverAsync(session, source, credit, closed);
            }

            var expiry = clock.Now.AddSeconds(10);
            await AuthorizeOrdersAsync(cbs, key, expiry, identity);
            var sender = new SenderLink(session, "send", "orders");
            foreach (var group in new[] { "expired", "expired", "renewed" })
            {
                using var item = new Message(group) { Properties = new Properties { GroupId = group } };
                await sender.SendAsync(item, CallTimeout);
            }
            var closed = new TaskCompletionSource<Error>(TaskCreationOptions.RunContinuationsAsynchronously);
            var expired = await ReceiverAsync("expired", 2, closed);
            using var first = await expired.ReceiveAsync(CallTimeout);
            using var pending = await expired.ReceiveAsync(CallTimeout);
            Assert.NotNull(first);
            Assert.NotNull(pending);
            var renewed = await ReceiverAsync("renewed", 1);
            using var third = await renewed.ReceiveAsync(CallTimeout);
            Assert.NotNull(third);
            clock.Now = expiry.AddSeconds(1);
            expired.Accept(first);
            Assert.Equal(ErrorCode.UnauthorizedAccess, (await closed.Task.WaitAsync(CallTimeout)).Condition);

            await AuthorizeOrdersAsync(cbs, key, clock.Now.AddHours(1), identity);
            renewed.Accept(third);
            // The other delivery on the detached link must be released immediately.
            var retry = await ReceiverAsync("expired", 1);
            using var redelivery = await retry.ReceiveAsync(CallTimeout);
            Assert.NotNull(redelivery);
            Assert.Equal("expired", redelivery.Body);
            Assert.False(renewed.IsClosed);
            // The renewed completion succeeded and both expired deliveries survived.
            var reader = host.CreateManagementReader();
            var entity = Assert.Single((await reader.ListEntitiesAsync(
                new(Management.EntityKind.Queue), timeout.Token)).Items);
            // Accept sends a settled disposition; the management reader can
            // observe the queue before that frame has been processed.
            var started = TimeProvider.System.GetTimestamp();
            var counts = await reader.GetCountsAsync(entity.Id, timeout.Token);
            while (counts.Active + counts.Locked == 3 && TimeProvider.System.GetElapsedTime(started) < CallTimeout)
            {
                await Task.Delay(10, timeout.Token);
                counts = await reader.GetCountsAsync(entity.Id, timeout.Token);
            }
            Assert.Equal(2, counts.Active + counts.Locked);
            retry.Accept(redelivery);
        }
        finally
        {
            await connection.CloseAsync(CallTimeout);
        }
    }

    [Fact]
    public async Task Transaction_cannot_commit_a_settlement_after_listen_expires()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var security = CreateSecurity(key, "Send,Listen");
        var port = FreePort();
        var clock = new ControllableTimeProvider(new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero));
        using var host = new AmqpHost(port, security: security, timeProvider: clock);
        host.Start();
        var connection = await CreateAnonymousTlsFactory(security.TlsCertificate!).CreateAsync(
            new Address($"amqps://127.0.0.1:{port}"), timeout.Token);
        try
        {
            var session = new Session(connection);
            var controller = new SenderLink(session, "coordinator", new Attach
            {
                Source = new Source(), Target = new Coordinator()
            }, null);
            async Task<Outcome> Command(object command)
            {
                var result = new TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously);
                using var request = new Message(command);
                controller.Send(request, (_, _, outcome, _) => result.TrySetResult(outcome), null);
                return await result.Task.WaitAsync(CallTimeout);
            }

            var expiry = clock.Now.AddSeconds(10);
            await AuthorizeOrdersAsync(new SenderLink(session, "token", "$cbs"), key, expiry);
            var id = Assert.IsType<Declared>(await Command(new Declare())).TxnId;
            using var item = new Message("staged");
            await new SenderLink(session, "send", "orders").SendAsync(item, CallTimeout);
            var receiver = await AttachReceiverAsync(session, new Source { Address = "orders" }, 1);
            using var delivery = await receiver.ReceiveAsync(CallTimeout);
            Assert.NotNull(delivery);
            receiver.Complete(delivery, new TransactionalState { TxnId = id, Outcome = new Accepted() });
            // Complete is one-way. A round trip on the same AMQP session
            // ensures the broker stages the disposition before Listen expires.
            var barrier = Assert.IsType<Declared>(await Command(new Declare()));
            Assert.IsType<Accepted>(await Command(new Discharge { TxnId = barrier.TxnId, Fail = true }));
            clock.Now = expiry.AddSeconds(1);
            var rejected = Assert.IsType<Rejected>(await Command(new Discharge { TxnId = id, Fail = false }));
            Assert.Equal(ErrorCode.UnauthorizedAccess, rejected.Error.Condition);
        }
        finally
        {
            await connection.CloseAsync(CallTimeout);
        }
    }

    [Fact]
    public async Task Cbs_token_validation_uses_injected_time_provider()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var ct = timeout.Token;
        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(32));
        using var security = CreateSecurity(key, "Send");
        var now = new DateTimeOffset(2020, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var clock = new ControllableTimeProvider(now);
        var port = FreePort();
        using var host = new AmqpHost(port, security: security, timeProvider: clock);
        host.Start();

        var factory = CreateAnonymousTlsFactory(security.TlsCertificate!);
        var connection = await factory.CreateAsync(new Address($"amqps://127.0.0.1:{port}"), ct);
        try
        {
            var session = new Session(connection);
            var responses = new ReceiverLink(session, "cbs-responses", new Attach
            {
                Source = new Source { Address = "$cbs" },
                Target = new Target { Address = "cbs-reply" }
            }, null);
            responses.SetCredit(1, autoRestore: false);
            var sender = new SenderLink(session, "cbs-clock", "$cbs");
            var token = CreateToken("amqps://127.0.0.1/", "root", key, now.AddMinutes(5));

            var accepted = await PutTokenAsync(sender, responses, token, ct);
            Assert.Equal(202, accepted.ApplicationProperties["status-code"]);

            clock.Now = now.AddMinutes(6);
            responses.SetCredit(1, autoRestore: false);
            var rejected = await PutTokenAsync(sender, responses, token, ct);
            Assert.Equal(401, rejected.ApplicationProperties["status-code"]);
        }
        finally
        {
            await connection.CloseAsync(CallTimeout);
        }
    }

    private static async Task<ReceiverLink> AttachReceiverAsync(Session session, Source source, int credit,
        TaskCompletionSource<Error>? closed = null)
    {
        var attached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var link = new ReceiverLink(session, Guid.NewGuid().ToString(),
            new Attach { Source = source, Target = new Target() }, (_, _) => attached.TrySetResult());
        link.AddClosedCallback((_, error) =>
        {
            closed?.TrySetResult(error);
            if (!attached.Task.IsCompleted)
            {
                attached.TrySetException(new AmqpException(error ?? new Error(ErrorCode.DetachForced)));
            }
        });
        // Wait for the peer to establish the link handle before sending flow.
        await attached.Task.WaitAsync(CallTimeout);
        link.SetCredit(credit, autoRestore: false);
        return link;
    }

    private static async Task<Message> PutTokenAsync(SenderLink sender, ReceiverLink responses, string token,
        CancellationToken ct)
    {
        using var message = new Message(token)
        {
            Properties = new Properties(),
            ApplicationProperties = new ApplicationProperties
            {
                ["operation"] = "put-token",
                ["type"] = "servicebus.windows.net:sastoken",
                ["name"] = "amqp://127.0.0.1/orders"
            }
        };
        await sender.SendAsync(message, CallTimeout);
        return await responses.ReceiveAsync(CallTimeout).WaitAsync(ct)
            ?? throw new InvalidOperationException("No CBS response was received.");
    }

    private static async Task AuthorizeOrdersAsync(SenderLink cbs, string key, DateTimeOffset expires,
        SyntheticIdentity? identity = null)
    {
        // Synthetic tickets have a fixed one-hour lifetime.
        var token = identity is null
            ? CreateToken("amqps://127.0.0.1/orders", "root", key, expires)
            : identity.Issue(expires.AddHours(-1)).Value;
        using var request = new Message(token)
        {
            Properties = new Properties(),
            ApplicationProperties = new ApplicationProperties
            {
                ["operation"] = "put-token", ["name"] = "amqps://127.0.0.1/orders",
                ["type"] = identity is null ? "servicebus.windows.net:sastoken" : "jwt"
            }
        };
        await cbs.SendAsync(request, CallTimeout);
    }

    private static LocalSecurityOptions CreateSecurity(string key, string rights)
    {
        var policies = SasPolicySet.Parse($$"""{"Policies":[{"Name":"root","Key":"{{key}}","Rights":"{{rights}}"}]}""");
        return new LocalSecurityOptions(policies, "127.0.0.1", CreateCertificate());
    }

    private static X509Certificate2 CreateCertificate()
    {
        var key = RSA.Create(2048);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddMinutes(-5), DateTimeOffset.UtcNow.AddHours(1));
        try
        {
            return X509Certificate2.CreateFromPem(certificate.ExportCertificatePem(), key.ExportPkcs8PrivateKeyPem());
        }
        finally
        {
            key.Dispose();
        }
    }

    private static ServiceBusClient CreateTlsClient(int port, string keyName, string key, X509Certificate2 certificate,
        string hostname = "127.0.0.1") =>
        new($"Endpoint=sb://{hostname}:{port};SharedAccessKeyName={keyName};SharedAccessKey={key};",
            new ServiceBusClientOptions
            {
                CustomEndpointAddress = new Uri($"amqps://127.0.0.1:{port}"),
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout },
                CertificateValidationCallback = ValidateCertificate(certificate)
            });

    private static ServiceBusClient CreateTokenClient(int port, string token, X509Certificate2 certificate) =>
        new($"Endpoint=sb://127.0.0.1:{port};SharedAccessSignature={token};",
            new ServiceBusClientOptions
            {
                CustomEndpointAddress = new Uri($"amqps://127.0.0.1:{port}"),
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = CallTimeout },
                CertificateValidationCallback = ValidateCertificate(certificate)
            });

    private static RemoteCertificateValidationCallback ValidateCertificate(X509Certificate2 certificate) =>
        (_, remote, _, _) => remote is not null &&
            remote.GetCertHashString(HashAlgorithmName.SHA256) == certificate.GetCertHashString(HashAlgorithmName.SHA256);

    private static ConnectionFactory CreateAnonymousTlsFactory(X509Certificate2 certificate)
    {
        var factory = new ConnectionFactory { SASL = { Profile = SaslProfile.Anonymous } };
        factory.SSL.RemoteCertificateValidationCallback = ValidateCertificate(certificate);
        return factory;
    }

    private static async Task AssertUnauthorizedAsync(ServiceBusClient client, string entity)
    {
        using var timeout = new CancellationTokenSource(CallTimeout);
        await using (client)
        {
            await using var sender = client.CreateSender(entity);
            await Assert.ThrowsAsync<UnauthorizedAccessException>(() =>
                sender.SendMessageAsync(new ServiceBusMessage("denied"), timeout.Token));
        }
    }

    private static string CreateToken(string resource, string keyName, string key, DateTimeOffset expires)
    {
        var encodedResource = WebUtility.UrlEncode(resource);
        var expiry = expires.ToUnixTimeSeconds().ToString(System.Globalization.CultureInfo.InvariantCulture);
        using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(key));
        var signature = Convert.ToBase64String(hmac.ComputeHash(Encoding.UTF8.GetBytes($"{encodedResource}\n{expiry}")));
        return $"SharedAccessSignature sr={encodedResource}&sig={WebUtility.UrlEncode(signature)}&se={expiry}&skn={WebUtility.UrlEncode(keyName)}";
    }

    private static int FreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}
