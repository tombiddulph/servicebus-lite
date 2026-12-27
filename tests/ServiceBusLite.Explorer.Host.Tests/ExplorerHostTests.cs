using System.Net;
using System.Net.Http.Json;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Components.Web;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBusLite.Explorer;
using ServiceBusLite.Explorer.Host;
using ServiceBusLite.Fixtures;
using ServiceBusLite.Management;
using ServiceBusLite.Management.Local;
using ServiceBusLite.Management.Tests;
using Xunit;

namespace ServiceBusLite.Explorer.Host.Tests;

public sealed class ExplorerHostTests
{
    private const string Root = "/$explorer/";
    private const string Api = Root + "api/v1/";
    private const string Hub = Root + "_blazor";
    private const string Negotiate = Hub + "/negotiate?negotiateVersion=1";
    private const string Styles = Root + "_content/ServiceBusLite.Explorer/explorer.css";
    private const string Script = Root + "_framework/blazor.web.js";
    private static readonly ConditionalWeakTable<LocalManagementServer, string> ServerInstances =
    [];

    [Theory]
    [InlineData("http://localhost:15401", true)]
    [InlineData("http://127.0.0.1:15401", true)]
    [InlineData("http://127.1:15401", false)]
    [InlineData("http://localhost:0", false)]
    [InlineData("http://localhost:15401/", false)]
    [InlineData("http://localhost:15401@bad.invalid", false)]
    [InlineData("http://*:5300", false)]
    [InlineData("https://localhost:15401", false)]
    [InlineData("http://messaging:5300", false)]
    public void Only_literal_loopback_origins_can_be_pinned(string origin, bool valid) =>
        Assert.Equal(valid, ExplorerHosting.ValidOrigin(origin));

    [Fact]
    public async Task Host_serves_offline_shell_assets_and_reads_over_ipc()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        await using var host = await StartHostAsync(server);
        using var http = Client(host);

        using (var shell = await http.GetAsync(Root))
        {
            Assert.Equal(HttpStatusCode.OK, shell.StatusCode);
            Assert.True(shell.Headers.CacheControl?.NoStore);
            Assert.Equal("DENY", shell.Headers.GetValues("X-Frame-Options").Single());
            Assert.Equal("nosniff", shell.Headers.GetValues("X-Content-Type-Options").Single());
            Assert.Contains(
                "frame-ancestors 'none'",
                shell.Headers.GetValues("Content-Security-Policy").Single()
            );
            var html = await shell.Content.ReadAsStringAsync();
            Assert.Contains("<base href=\"/$explorer/\"", html);
            Assert.Contains("in-memory", html);
            Assert.Contains("Explorer", html);
            Assert.DoesNotContain("https://", html);
        }

        foreach (
            var asset in new[]
            {
                Styles,
                Root + "_content/ServiceBusLite.Explorer/explorer.js",
                Root + "_content/ServiceBusLite.Explorer/json-editor.js",
                Script,
            }
        )
        {
            using var response = await http.GetAsync(asset);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.True(response.Headers.CacheControl?.NoStore);
            Assert.Equal("DENY", response.Headers.GetValues("X-Frame-Options").Single());
        }

        using var namespaceResponse = await http.GetAsync(Api + "namespace");
        namespaceResponse.EnsureSuccessStatusCode();
        using var namespaceJson = JsonDocument.Parse(
            await namespaceResponse.Content.ReadAsStringAsync()
        );
        Assert.True(namespaceJson.RootElement.GetProperty("ready").GetBoolean());
        Assert.Equal("in-memory", namespaceJson.RootElement.GetProperty("storageMode").GetString());

        var entities = await http.GetFromJsonAsync<JsonElement>(
            Api + "entities?kind=Queue&search=orders&exactName=true"
        );
        Assert.Equal(
            "orders",
            entities.GetProperty("items")[0].GetProperty("id").GetProperty("name").GetString()
        );
        Assert.True(services.LastEntityQuery?.ExactName);

        var queue = await http.GetFromJsonAsync<JsonElement>(Api + "entity?kind=Queue&name=orders");
        Assert.Equal("v1", queue.GetProperty("version").GetString());
        var rules = await http.GetFromJsonAsync<JsonElement>(
            Api + "rules?topic=events&subscription=all"
        );
        Assert.Equal("v1", rules.GetProperty("version").GetString());

        var counts = await http.GetFromJsonAsync<JsonElement>(
            Api + $"counts?kind=Queue&name=orders&instanceId={ManagementExamples.Orders.InstanceId}"
        );
        Assert.Equal(2, counts.GetProperty("active").GetInt32());

        using var body = await http.GetAsync(
            Api
                + $"body?kind=Queue&name=orders&instanceId={ManagementExamples.Orders.InstanceId}&subqueue=Main&sequenceNumber=42"
        );
        body.EnsureSuccessStatusCode();
        Assert.Equal("application/octet-stream", body.Content.Headers.ContentType?.MediaType);
        Assert.Equal("attachment", body.Content.Headers.ContentDisposition?.DispositionType);
        Assert.Equal(
            """{"orderId":97}""",
            Encoding.UTF8.GetString(await body.Content.ReadAsByteArrayAsync())
        );

        using var health = await http.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, health.StatusCode);
        Assert.Equal("""{"ready":true}""", await health.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Boundary_guards_host_origin_hub_and_commands()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        await using var host = await StartHostAsync(server);
        using var http = Client(host);
        var origin = host.Endpoint.GetLeftPart(UriPartial.Authority);

        foreach (
            var authority in new[]
            {
                "localhost:1",
                $"localhost.:{host.Endpoint.Port}",
                $"127.1:{host.Endpoint.Port}",
                $"bad.invalid:{host.Endpoint.Port}",
            }
        )
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, Styles);
            request.Headers.Host = authority;
            request.Headers.Add("Origin", $"http://{authority}");
            request.Headers.Add("X-Forwarded-Host", host.Endpoint.Authority);
            Assert.Equal(HttpStatusCode.BadRequest, (await http.SendAsync(request)).StatusCode);
        }

        Assert.Equal(
            HttpStatusCode.BadRequest,
            (await http.DeleteAsync("/$explorer%2fapi")).StatusCode
        );
        using (var escaped = new HttpRequestMessage(HttpMethod.Get, "/%24ExPlOrEr/connection"))
        {
            escaped.Headers.Add("Origin", "http://bad.invalid");
            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(escaped)).StatusCode);
        }

        foreach (var method in new[] { HttpMethod.Post, HttpMethod.Delete })
        {
            using var request = new HttpRequestMessage(method, Root + "api/v1/send");
            request.Headers.Add("Origin", "http://bad.invalid");
            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(request)).StatusCode);
        }

        foreach (
            var invalid in new[]
            {
                null,
                "null",
                "http://127.0.0.1:1",
                $"https://{host.Endpoint.Authority}",
                $"http://localhost:{host.Endpoint.Port}",
            }
        )
        {
            using var request = new HttpRequestMessage(HttpMethod.Post, Negotiate);
            if (invalid is not null)
            {
                request.Headers.Add("Origin", invalid);
            }

            Assert.Equal(HttpStatusCode.Forbidden, (await http.SendAsync(request)).StatusCode);
        }

        http.DefaultRequestHeaders.Add("Origin", origin);
        using var negotiation = await http.PostAsync(Negotiate, null);
        negotiation.EnsureSuccessStatusCode();
        Assert.True(negotiation.Headers.CacheControl?.NoStore);
        using var payload = JsonDocument.Parse(await negotiation.Content.ReadAsStringAsync());
        var token = payload.RootElement.GetProperty("connectionToken").GetString()!;
        var uri = new Uri($"ws://{host.Endpoint.Authority}{Hub}?id={Uri.EscapeDataString(token)}");
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using (var rejected = new ClientWebSocket())
        {
            rejected.Options.CollectHttpResponseDetails = true;
            rejected.Options.SetRequestHeader("Origin", "http://bad.invalid");
            await Assert.ThrowsAsync<WebSocketException>(() =>
                rejected.ConnectAsync(uri, timeout.Token)
            );
            Assert.Equal(HttpStatusCode.Forbidden, rejected.HttpStatusCode);
        }

        using (var socket = new ClientWebSocket())
        {
            socket.Options.SetRequestHeader("Origin", origin);
            await socket.ConnectAsync(uri, timeout.Token);
            await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, null, timeout.Token);
            Assert.Equal(WebSocketState.Closed, socket.State);
        }

        // Commands require an exact JSON content type, a valid antiforgery token and the Origin header.
        var send = new
        {
            destination = new
            {
                kind = "Queue",
                name = "orders",
                instanceId = ManagementExamples.Orders.InstanceId,
            },
            body = "aGVsbG8=",
        };
        using (var noProof = await http.PostAsJsonAsync(Api + "send", send))
        {
            Assert.Equal(HttpStatusCode.Forbidden, noProof.StatusCode);
        }

        var session = await SessionAsync(host);
        using var wrongType = new StringContent(
            JsonSerializer.Serialize(send),
            Encoding.UTF8,
            "text/plain"
        );
        wrongType.Headers.Add("RequestVerificationToken", session.Token);
        Assert.Equal(
            HttpStatusCode.UnsupportedMediaType,
            (await http.PostAsync(Api + "send", wrongType)).StatusCode
        );

        using var sent = await session.Client.PostAsJsonAsync(Api + "send", send);
        sent.EnsureSuccessStatusCode();
        Assert.Equal("hello"u8.ToArray(), Assert.Single(services.Sends).Body.ToArray());

        var entity = new
        {
            kind = "Queue",
            name = "orders",
            instanceId = ManagementExamples.Orders.InstanceId,
        };
        using var noConfirm = await session.Client.PostAsJsonAsync(
            Api + "cancel-scheduled",
            new
            {
                key = new
                {
                    entity,
                    subqueue = "Main",
                    sequenceNumber = "7",
                },
                confirm = false,
            }
        );
        Assert.Equal(HttpStatusCode.BadRequest, noConfirm.StatusCode);
        Assert.Empty(services.Cancels);
        using var cancelled = await session.Client.PostAsJsonAsync(
            Api + "cancel-scheduled",
            new
            {
                key = new
                {
                    entity,
                    subqueue = "Main",
                    sequenceNumber = "7",
                },
                confirm = true,
            }
        );
        cancelled.EnsureSuccessStatusCode();
        Assert.Equal(7, Assert.Single(services.Cancels).SequenceNumber);

        using var preview = await session.Client.PostAsJsonAsync(Api + "preview-routing", send);
        preview.EnsureSuccessStatusCode();
        using var routing = JsonDocument.Parse(await preview.Content.ReadAsStringAsync());
        Assert.Equal(
            "all",
            routing.RootElement.GetProperty("subscriptions")[0].GetProperty("name").GetString()
        );
        Assert.False(routing.RootElement.GetProperty("recursive").GetBoolean());

        using var recursivePreview = await session.Client.PostAsJsonAsync(
            Api + "preview-routing",
            new
            {
                destination = entity,
                body = Convert.ToBase64String("hello"u8.ToArray()),
                recursive = true,
                maxDepth = 5,
            }
        );
        recursivePreview.EnsureSuccessStatusCode();
        using var recursiveRouting = JsonDocument.Parse(
            await recursivePreview.Content.ReadAsStringAsync()
        );
        Assert.True(recursiveRouting.RootElement.GetProperty("recursive").GetBoolean());
        Assert.Equal(5, services.LastPreviewOptions?.MaxDepth);
        Assert.Equal(
            "depot-bristol",
            recursiveRouting
                .RootElement.GetProperty("finalDeliveries")[0]
                .GetProperty("name")
                .GetString()
        );
        Assert.Equal(
            "Delivered",
            recursiveRouting.RootElement.GetProperty("hops")[1].GetProperty("outcome").GetString()
        );
        Assert.Contains(
            "current rules",
            recursiveRouting.RootElement.GetProperty("note").GetString(),
            StringComparison.OrdinalIgnoreCase
        );

        using var invalidRecursive = await session.Client.PostAsJsonAsync(
            Api + "preview-routing",
            new
            {
                destination = entity,
                body = Convert.ToBase64String("hello"u8.ToArray()),
                recursive = true,
                maxDepth = 99,
            }
        );
        Assert.Equal(HttpStatusCode.BadRequest, invalidRecursive.StatusCode);

        using var search = await session.Client.PostAsJsonAsync(
            Api + "search",
            new { query = new { entity, subject = "created" }, fromSequence = 0 }
        );
        search.EnsureSuccessStatusCode();
        using var found = JsonDocument.Parse(await search.Content.ReadAsStringAsync());
        Assert.Equal(2, found.RootElement.GetProperty("items").GetArrayLength());
    }

    [Fact]
    public async Task Editable_configuration_entities_and_rules_can_be_updated_through_explorer_api()
    {
        var services = new LocalTestServices();
        for (var index = 1; index < services.Examples.Entities.Count; index++)
        {
            services.Examples.Entities[index] = services.Examples.Entities[index] with
            {
                ConfigurationOwned = false,
                CanEdit = true,
            };
        }

        await using var server = await StartServerAsync(services);
        await using var host = await StartHostAsync(server);
        var session = await SessionAsync(host);
        using var client = session.Client;

        using (var rules = await client.GetAsync(Api + "rules?topic=events&subscription=all"))
        {
            rules.EnsureSuccessStatusCode();
            using var payload = JsonDocument.Parse(await rules.Content.ReadAsStringAsync());
            Assert.False(payload.RootElement.GetProperty("configurationOwned").GetBoolean());
            Assert.True(payload.RootElement.GetProperty("version").GetString() is not null);
        }

        var target = new
        {
            kind = "Subscription",
            topic = "events",
            name = "all",
        };
        var edit = new
        {
            target,
            rule = new
            {
                name = "route",
                sqlFilter = "region = 'east'",
                sqlAction = "SET version = 'edited'",
            },
            version = "v1",
        };
        using (var updated = await client.PutAsJsonAsync(Api + "rule", edit))
        {
            updated.EnsureSuccessStatusCode();
            using var payload = JsonDocument.Parse(await updated.Content.ReadAsStringAsync());
            Assert.False(payload.RootElement.GetProperty("configurationOwned").GetBoolean());
            Assert.Equal(
                "region = 'east'",
                payload.RootElement.GetProperty("rules")[0].GetProperty("sqlFilter").GetString()
            );
            Assert.Equal(1, services.SaveRuleCalls);
        }

        var snapshot = new
        {
            target,
            version = "v1",
            settings = new { status = "Disabled" },
        };
        using (var changed = await client.PutAsJsonAsync(Api + "entity", snapshot))
        {
            changed.EnsureSuccessStatusCode();
            using var payload = JsonDocument.Parse(await changed.Content.ReadAsStringAsync());
            Assert.False(payload.RootElement.GetProperty("configurationOwned").GetBoolean());
            Assert.Equal("Disabled", services.LastSettings?.Value);
        }
    }

    [Fact]
    public async Task Session_ids_round_trip_through_send_and_routing_preview_json_commands()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        await using var host = await StartHostAsync(server);
        var session = await SessionAsync(host);
        using var http = session.Client;
        var draft = new
        {
            destination = new
            {
                kind = "Queue",
                name = "orders",
                instanceId = ManagementExamples.Orders.InstanceId,
            },
            body = "aGVsbG8=",
            sessionId = "order-42",
            replyToSessionId = "reply-7",
        };

        using var sent = await http.PostAsJsonAsync(Api + "send", draft);
        sent.EnsureSuccessStatusCode();
        var recorded = Assert.Single(services.Sends);
        Assert.Equal("order-42", recorded.SessionId);
        Assert.Equal("reply-7", recorded.ReplyToSessionId);

        using var preview = await http.PostAsJsonAsync(Api + "preview-routing", draft);
        preview.EnsureSuccessStatusCode();
        Assert.Equal("order-42", services.LastPreviewRequest?.SessionId);
        Assert.Equal("reply-7", services.LastPreviewRequest?.ReplyToSessionId);
    }

    [Fact]
    public async Task Pinned_origin_rejects_other_loopback_authorities_and_siblings()
    {
        var port = FreePort();
        await using var server = await StartServerAsync(new LocalTestServices());
        await using var host = await ExplorerHostServer.StartAsync(
            new ExplorerHostOptions
            {
                Port = port,
                UiOrigin = $"http://localhost:{port}",
                LocalManagement = ClientOptions(server),
            }
        );
        using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{port}") };
        foreach (
            var authority in new[]
            {
                $"localhost:{port}",
                $"localhost:{port + 1}",
                $"127.0.0.1:{port}",
            }
        )
        {
            using var request = new HttpRequestMessage(HttpMethod.Get, Root);
            request.Headers.Host = authority;
            request.Headers.Add("Origin", $"http://{authority}");
            using var response = await http.SendAsync(request);
            Assert.Equal(
                authority == $"localhost:{port}" ? HttpStatusCode.OK : HttpStatusCode.BadRequest,
                response.StatusCode
            );
        }

        using var health = await http.GetAsync("/health");
        Assert.Equal(HttpStatusCode.OK, health.StatusCode);
    }

    [Fact]
    public async Task Reduced_capabilities_hide_optional_views_and_routes()
    {
        var reader = new ManagementExamples();
        await using var server = await StartScopedServerAsync(
            new LocalManagementServerOptions { Enabled = true, Reader = reader }
        );
        await using var host = await StartHostAsync(server);
        using var http = Client(host);
        var html = await http.GetStringAsync(Root);
        Assert.Contains("Service Bus Lite", html);
        Assert.DoesNotContain("href=\"activity\"", html);
        Assert.DoesNotContain("href=\"metrics\"", html);
        Assert.DoesNotContain("href=\"configuration\"", html);
        Assert.DoesNotContain("href=\"snapshots\"", html);

        using var namespaceResponse = await http.GetAsync(Api + "namespace");
        namespaceResponse.EnsureSuccessStatusCode();
        foreach (
            var route in new[]
            {
                "entity?kind=Queue&name=orders",
                "rules?topic=events&subscription=all",
                "snapshots",
            }
        )
        {
            using var missing = await http.GetAsync(Api + route);
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        }

        var session = await SessionAsync(host);
        using var send = await session.Client.PostAsJsonAsync(
            Api + "send",
            new
            {
                destination = new
                {
                    kind = "Queue",
                    name = "orders",
                    instanceId = ManagementExamples.Orders.InstanceId,
                },
                body = "aGVsbG8=",
            }
        );
        Assert.Contains(
            send.StatusCode,
            new[] { HttpStatusCode.NotFound, HttpStatusCode.MethodNotAllowed }
        );
        using var receive = await session.Client.PostAsJsonAsync(
            Api + "receive",
            new
            {
                entity = new
                {
                    kind = "Queue",
                    name = "orders",
                    instanceId = ManagementExamples.Orders.InstanceId,
                },
            }
        );
        Assert.Contains(
            receive.StatusCode,
            new[] { HttpStatusCode.NotFound, HttpStatusCode.MethodNotAllowed }
        );
    }

    [Fact]
    public async Task Http_receive_and_removal_owners_are_isolated_and_host_disposal_releases_sessions()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        var host = await StartHostAsync(server);
        var ownerSession = await SessionAsync(host);
        using var owner = ownerSession.Client;
        var otherSession = await SessionAsync(host);
        using var other = otherSession.Client;
        var entity = new
        {
            kind = "Queue",
            name = "orders",
            instanceId = ManagementExamples.Orders.InstanceId,
        };

        using var received = await owner.PostAsJsonAsync(
            Api + "receive",
            new { entity, maxMessages = 1 }
        );
        received.EnsureSuccessStatusCode();
        using var receivedJson = JsonDocument.Parse(await received.Content.ReadAsStringAsync());
        var handle = receivedJson
            .RootElement.GetProperty("items")[0]
            .GetProperty("handle")
            .GetGuid();
        using var otherSettle = await other.PostAsJsonAsync(
            Api + "settle",
            new
            {
                entity,
                handles = new[] { handle },
                action = "Complete",
            }
        );
        otherSettle.EnsureSuccessStatusCode();
        using var otherOutcome = JsonDocument.Parse(await otherSettle.Content.ReadAsStringAsync());
        Assert.Equal("LockLost", otherOutcome.RootElement[0].GetProperty("outcome").GetString());
        using var settle = await owner.PostAsJsonAsync(
            Api + "settle",
            new
            {
                entity,
                handles = new[] { handle },
                action = "Complete",
            }
        );
        settle.EnsureSuccessStatusCode();
        using var ownerOutcome = JsonDocument.Parse(await settle.Content.ReadAsStringAsync());
        Assert.Equal("Succeeded", ownerOutcome.RootElement[0].GetProperty("outcome").GetString());

        var selection = new
        {
            entity,
            subqueue = "Main",
            sequenceNumbers = new[] { "42" },
        };
        using var preview = await owner.PostAsJsonAsync(Api + "preview-removal", selection);
        preview.EnsureSuccessStatusCode();
        using var review = JsonDocument.Parse(await preview.Content.ReadAsStringAsync());
        var reviewId = review.RootElement.GetProperty("reviewId").GetGuid();
        using var wrongOwner = await other.PostAsJsonAsync(
            Api + "remove",
            new
            {
                entity,
                subqueue = "Main",
                reviewId,
                confirmation = "orders",
            }
        );
        Assert.Equal(HttpStatusCode.Conflict, wrongOwner.StatusCode);
        using var removed = await owner.PostAsJsonAsync(
            Api + "remove",
            new
            {
                entity,
                subqueue = "Main",
                reviewId,
                confirmation = "orders",
            }
        );
        removed.EnsureSuccessStatusCode();
        using var reused = await owner.PostAsJsonAsync(
            Api + "remove",
            new
            {
                entity,
                subqueue = "Main",
                reviewId,
                confirmation = "orders",
            }
        );
        Assert.Equal(HttpStatusCode.Conflict, reused.StatusCode);

        Assert.NotEmpty(services.Sessions);
        Assert.All(services.Sessions, session => Assert.False(session.IsDisposed));
        await host.DisposeAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (services.Sessions.Any(session => !session.IsDisposed))
        {
            await Task.Delay(25, timeout.Token);
        }

        Assert.All(services.Sessions, session => Assert.True(session.IsDisposed));
    }

    [Fact]
    public async Task Host_fails_closed_without_ipc_and_reports_unavailable_after_broker_stops()
    {
        var wrongServer = await StartServerAsync(new LocalTestServices());
        try
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                ExplorerHostServer.StartAsync(
                    new ExplorerHostOptions
                    {
                        Port = 0,
                        LocalManagement = ClientOptions(wrongServer) with
                        {
                            Capability = "not-the-capability",
                        },
                    }
                )
            );
        }
        finally
        {
            await wrongServer.DisposeAsync();
        }

        var services = new LocalTestServices();
        var server = await StartServerAsync(services);
        await using var host = await StartHostAsync(server);
        using var http = Client(host);
        await server.DisposeAsync();
        using var response = await http.GetAsync(Api + "namespace");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, response.StatusCode);
        using var error = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        Assert.Equal("Unavailable", error.RootElement.GetProperty("code").GetString());
        using var health = await http.GetAsync("/health");
        Assert.Equal(HttpStatusCode.ServiceUnavailable, health.StatusCode);
        Assert.Equal("""{"ready":false}""", await health.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task Scoped_circuit_client_releases_its_receive_owner_and_never_reconnects_after_disposal()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        var client = new ScopedManagementClient(ClientOptions(server));
        var session = client.CreateSession();
        var delivered = await session.ReceiveAsync(
            new ReceiveRequest(ManagementExamples.Orders),
            default
        );
        Assert.Single(delivered.Items);
        Assert.NotEmpty(services.Sessions);
        Assert.False(services.Sessions[0].IsDisposed);

        await client.DisposeAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (services.Sessions.Any(item => !item.IsDisposed))
        {
            await Task.Delay(25, timeout.Token);
        }

        Assert.All(services.Sessions, item => Assert.True(item.IsDisposed));
        var error = await Assert.ThrowsAsync<ManagementException>(() =>
            client.GetBrokerAsync(default)
        );
        Assert.Equal(ManagementError.Unavailable, error.Error);
    }

    [Fact]
    public async Task Rendering_removal_panels_does_not_create_review_sessions()
    {
        var services = new LocalTestServices();
        await using var provider = new ServiceCollection()
            .AddLogging()
            .AddSingleton<IManagementReader>(services)
            .BuildServiceProvider();
        await using var renderer = new HtmlRenderer(
            provider,
            provider.GetRequiredService<ILoggerFactory>()
        );
        await renderer.Dispatcher.InvokeAsync(async () =>
        {
            foreach (var message in services.Examples.Messages)
            {
                var panel = await renderer.RenderComponentAsync<RemovalPanel>(
                    ParameterView.FromDictionary(
                        new Dictionary<string, object?>
                        {
                            [nameof(RemovalPanel.Rows)] = new[] { message.Summary },
                            [nameof(RemovalPanel.Selected)] = message.Summary.Key,
                            [nameof(RemovalPanel.Scope)] = "current page",
                        }
                    )
                );
                Assert.Contains("Review deletion", panel.ToHtmlString(), StringComparison.Ordinal);
            }
        });
        Assert.Empty(services.RemovalSessions);
    }

    [Fact]
    public async Task Repeated_review_disposal_releases_connections_and_preserves_other_pending_reviews()
    {
        await using var server = await StartScopedServerAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Reader = new LocalTestServices(),
                MaxConnections = 5,
            }
        );
        await using var client = new ScopedManagementClient(ClientOptions(server));
        var orders = ManagementExamples.Orders;
        var selection = new RemovalSelection(orders, Subqueue.Main, [1, 2]);
        var first = client.CreateRemovalSession();
        var review = first.Preview(selection, default);
        for (var i = 0; i < 20; i++)
        {
            var session = client.CreateRemovalSession();
            session.Preview(selection, default);
            var lifetime = Assert.IsAssignableFrom<IDisposable>(session);
            lifetime.Dispose();
            lifetime.Dispose();
            Assert.Throws<ManagementException>(() => session.Preview(selection, default));
            Assert.True((await client.GetBrokerAsync(default)).Ready);
        }

        Assert.Single(
            first.Remove(new(review.ReviewId, orders, Subqueue.Main, orders.Name), default).Removed
        );
        await client.DisposeAsync();
        Assert.Throws<ManagementException>(() => first.Preview(selection, default));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Disposal_does_not_interrupt_an_in_flight_removal(bool disposeCircuit)
    {
        using var release = new ManualResetEventSlim();
        var removal = new BlockingRemoval(release);
        await using var server = await StartScopedServerAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Reader = new LocalTestServices(),
                Removal = removal,
            }
        );
        await using var client = new ScopedManagementClient(ClientOptions(server));
        var session = client.CreateRemovalSession();
        var orders = ManagementExamples.Orders;
        var selection = new RemovalSelection(orders, Subqueue.Main, [1, 2]);
        var review = session.Preview(selection, default);
        var pending = Task.Run(() =>
            session.Remove(new(review.ReviewId, orders, Subqueue.Main, orders.Name), default)
        );
        try
        {
            await removal.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
            if (disposeCircuit)
            {
                await client.DisposeAsync();
            }
            else
            {
                Assert.IsAssignableFrom<IDisposable>(session).Dispose();
            }
            Assert.Throws<ManagementException>(() => session.Preview(selection, default));
        }
        finally
        {
            release.Set();
        }

        Assert.Single((await pending).Removed);
    }

    [Fact]
    public async Task Startup_waits_for_the_selected_management_instance_and_recovers_after_restart()
    {
        var instance = $"exp-{Guid.NewGuid():N}"[..20];
        var other = $"other-{Guid.NewGuid():N}"[..20];
        var options = new ExplorerHostOptions
        {
            ManagementStartupTimeout = TimeSpan.FromSeconds(5),
            LocalManagement = new LocalManagementClientOptions { Instance = instance },
        };
        await using var unrelated = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = other,
                Reader = new ScopedTestServices(other),
            }
        );
        var pending = ExplorerHostServer.StartAsync(options);
        await Task.Delay(300);
        Assert.False(pending.IsCompleted);
        await using (
            var server = await LocalManagementServer.StartAsync(
                new LocalManagementServerOptions
                {
                    Enabled = true,
                    Instance = instance,
                    Reader = new ScopedTestServices(instance),
                }
            )
        )
        {
            await using var host = await pending;
            using var http = Client(host);
            using var result = await http.GetFromJsonAsync<JsonDocument>(Api + "namespace");
            Assert.Equal(instance, result!.RootElement.GetProperty("version").GetString());
        }
        var restarting = ExplorerHostServer.StartAsync(options);
        await Task.Delay(300);
        Assert.False(restarting.IsCompleted);
        await using var restarted = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = new ScopedTestServices(instance),
            }
        );
        await using var secondHost = await restarting;
        using var secondHttp = Client(secondHost);
        using var secondResult = await secondHttp.GetFromJsonAsync<JsonDocument>(Api + "namespace");
        Assert.Equal(instance, secondResult!.RootElement.GetProperty("version").GetString());
    }

    [Fact]
    public async Task Startup_wait_is_bounded_and_cancellable()
    {
        var instance = $"exp-{Guid.NewGuid():N}"[..20];
        var options = new ExplorerHostOptions
        {
            ManagementStartupTimeout = TimeSpan.FromMilliseconds(400),
            LocalManagement = new LocalManagementClientOptions { Instance = instance },
        };
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ExplorerHostServer.StartAsync(options)
        );
        Assert.Contains(instance, error.Message);
        Assert.Contains("Timed out", error.Message);
        using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            ExplorerHostServer.StartAsync(
                options with
                {
                    ManagementStartupTimeout = TimeSpan.FromSeconds(5),
                },
                cancellation.Token
            )
        );
    }

    [Fact]
    public async Task Startup_reports_incompatible_management_protocol()
    {
        var instance = $"exp-{Guid.NewGuid():N}"[..20];
        await using var server = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instance,
                Reader = new ScopedTestServices(instance),
            }
        );
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            ExplorerHostServer.StartAsync(
                new ExplorerHostOptions
                {
                    ManagementStartupTimeout = TimeSpan.FromSeconds(5),
                    LocalManagement = new LocalManagementClientOptions
                    {
                        Instance = instance,
                        ProtocolVersion = 999,
                    },
                }
            )
        );
        Assert.Contains(instance, error.Message);
        Assert.Contains("compatible", error.Message);
        Assert.IsType<LocalChannelException>(error.InnerException);
    }

    [Fact]
    public async Task Concurrent_scoped_explorer_hosts_report_respective_brokers()
    {
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var instanceA = $"exp-a-{suffix}";
        var instanceB = $"exp-b-{suffix}";
        var servicesA = new ScopedTestServices(instanceA);
        var servicesB = new ScopedTestServices(instanceB);

        await using var serverA = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instanceA,
                Reader = servicesA,
            }
        );
        await using var serverB = await LocalManagementServer.StartAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Instance = instanceB,
                Reader = servicesB,
            }
        );

        await using var hostA = await ExplorerHostServer.StartAsync(
            new ExplorerHostOptions
            {
                Port = 0,
                LocalManagement = new LocalManagementClientOptions
                {
                    Instance = instanceA,
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    RequestTimeout = TimeSpan.FromSeconds(10),
                },
            }
        );
        await using var hostB = await ExplorerHostServer.StartAsync(
            new ExplorerHostOptions
            {
                Port = 0,
                LocalManagement = new LocalManagementClientOptions
                {
                    Instance = instanceB,
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    RequestTimeout = TimeSpan.FromSeconds(10),
                },
            }
        );

        Assert.NotEqual(hostA.Port, hostB.Port);

        using var httpA = Client(hostA);
        using var httpB = Client(hostB);

        using var nsA = await httpA.GetFromJsonAsync<JsonDocument>(Api + "namespace");
        using var nsB = await httpB.GetFromJsonAsync<JsonDocument>(Api + "namespace");
        Assert.Equal(instanceA, nsA!.RootElement.GetProperty("version").GetString());
        Assert.Equal(instanceB, nsB!.RootElement.GetProperty("version").GetString());

        var entitiesA = await httpA.GetFromJsonAsync<JsonElement>(Api + "entities?kind=Queue");
        var entitiesB = await httpB.GetFromJsonAsync<JsonElement>(Api + "entities?kind=Queue");
        Assert.Equal(
            $"orders-{instanceA}",
            entitiesA.GetProperty("items")[0].GetProperty("id").GetProperty("name").GetString()
        );
        Assert.Equal(
            $"orders-{instanceB}",
            entitiesB.GetProperty("items")[0].GetProperty("id").GetProperty("name").GetString()
        );

        var sessionA = await SessionAsync(hostA);
        using var clientA = sessionA.Client;
        var sessionB = await SessionAsync(hostB);
        using var clientB = sessionB.Client;
        using var sendA = await clientA.PostAsJsonAsync(
            Api + "send",
            new
            {
                destination = new
                {
                    kind = "Queue",
                    name = $"orders-{instanceA}",
                    instanceId = servicesA.Queue.InstanceId,
                },
                body = "ZnJvbS1h",
            }
        );
        using var sendB = await clientB.PostAsJsonAsync(
            Api + "send",
            new
            {
                destination = new
                {
                    kind = "Queue",
                    name = $"orders-{instanceB}",
                    instanceId = servicesB.Queue.InstanceId,
                },
                body = "ZnJvbS1i",
            }
        );
        sendA.EnsureSuccessStatusCode();
        sendB.EnsureSuccessStatusCode();

        Assert.Equal("from-a"u8.ToArray(), Assert.Single(servicesA.Inner.Sends).Body.ToArray());
        Assert.Equal("from-b"u8.ToArray(), Assert.Single(servicesB.Inner.Sends).Body.ToArray());

        using var receiveA = await clientA.PostAsJsonAsync(
            Api + "receive",
            new
            {
                entity = new
                {
                    kind = "Queue",
                    name = $"orders-{instanceA}",
                    instanceId = servicesA.Queue.InstanceId,
                },
                maxMessages = 1,
            }
        );
        using var receiveB = await clientB.PostAsJsonAsync(
            Api + "receive",
            new
            {
                entity = new
                {
                    kind = "Queue",
                    name = $"orders-{instanceB}",
                    instanceId = servicesB.Queue.InstanceId,
                },
                maxMessages = 1,
            }
        );
        receiveA.EnsureSuccessStatusCode();
        receiveB.EnsureSuccessStatusCode();
        Assert.Single(servicesA.Inner.Sessions);
        Assert.Single(servicesB.Inner.Sessions);
    }

    private sealed class ScopedTestServices : IManagementReader, IMessageSender, IManagementReceiver
    {
        public LocalTestServices Inner { get; } = new();
        public EntityId Queue { get; }
        private readonly string _tag;

        public ScopedTestServices(string tag)
        {
            _tag = tag;
            Queue = new EntityId(EntityKind.Queue, $"orders-{tag}", Guid.NewGuid());
        }

        public Task<BrokerSummary> GetBrokerAsync(CancellationToken cancellationToken) =>
            Task.FromResult(new BrokerSummary(true, _tag, "in-memory", ManagementExamples.Now));

        public Task<EntityPage> ListEntitiesAsync(
            EntityQuery query,
            CancellationToken cancellationToken
        ) =>
            Task.FromResult(
                new EntityPage(
                    query.Kind == EntityKind.Queue
                        ?
                        [
                            new EntitySummary(
                                Queue,
                                ConfigurationOwned: false,
                                CanEdit: true,
                                CanSend: true,
                                CanReceive: true
                            ),
                        ]
                        : [],
                    null
                )
            );

        public Task<MessageCounts> GetCountsAsync(
            EntityId entity,
            CancellationToken cancellationToken
        ) => Inner.GetCountsAsync(entity, cancellationToken);

        public Task<MessagePage> ListMessagesAsync(
            MessageQuery query,
            CancellationToken cancellationToken
        ) => Inner.ListMessagesAsync(query, cancellationToken);

        public Task<MessageDetail> GetMessageAsync(
            MessageKey key,
            CancellationToken cancellationToken
        ) => Inner.GetMessageAsync(key, cancellationToken);

        public Task<SendResult> SendAsync(
            SendRequest request,
            CancellationToken cancellationToken
        ) => Inner.SendAsync(request, cancellationToken);

        public Task CancelAsync(MessageKey key, CancellationToken cancellationToken) =>
            Inner.CancelAsync(key, cancellationToken);

        public IReceiveSession CreateSession() => Inner.CreateSession();
    }

    private sealed class BlockingRemoval(ManualResetEventSlim release)
        : IMessageRemoval,
            IRemovalSession
    {
        private readonly LocalTestRemovalSession _inner = new();
        public TaskCompletionSource Entered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public IRemovalSession CreateRemovalSession() => this;

        public RemovalReview Preview(
            RemovalSelection selection,
            CancellationToken cancellationToken
        ) => _inner.Preview(selection, cancellationToken);

        public RemovalOutcome Remove(
            ConfirmRemoval confirmation,
            CancellationToken cancellationToken
        )
        {
            Entered.SetResult();
            release.Wait(cancellationToken);
            return _inner.Remove(confirmation, cancellationToken);
        }

        public RedriveReview PreviewRedrive(
            RemovalSelection selection,
            CancellationToken cancellationToken
        ) => throw new NotSupportedException();

        public IReadOnlyList<RedriveResult> Redrive(
            ConfirmRemoval confirmation,
            CancellationToken cancellationToken,
            Action<RedriveResult>? progress = null
        ) => throw new NotSupportedException();
    }

    [Fact]
    public async Task Snapshot_api_requires_antiforgery_and_round_trips()
    {
        var services = new LocalTestServices();
        await using var server = await StartServerAsync(services);
        await using var host = await StartHostAsync(server);
        using var http = Client(host);
        var origin = host.Endpoint.GetLeftPart(UriPartial.Authority);
        http.DefaultRequestHeaders.Add("Origin", origin);

        using (var noProof = await http.PostAsJsonAsync(Api + "snapshots", new { name = "base" }))
        {
            Assert.Equal(HttpStatusCode.Forbidden, noProof.StatusCode);
        }

        var session = await SessionAsync(host);
        using (
            var saved = await session.Client.PostAsJsonAsync(
                Api + "snapshots",
                new { name = "base" }
            )
        )
        {
            Assert.Equal(HttpStatusCode.Created, saved.StatusCode);
            using var payload = JsonDocument.Parse(await saved.Content.ReadAsStringAsync());
            Assert.Equal("base", payload.RootElement.GetProperty("name").GetString());
            Assert.Equal(1, payload.RootElement.GetProperty("queueCount").GetInt32());
        }

        using (
            var invalid = await session.Client.PostAsJsonAsync(
                Api + "snapshots",
                new { name = "../bad" }
            )
        )
        {
            Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
        }

        var listed = await http.GetFromJsonAsync<JsonElement>(Api + "snapshots");
        Assert.Equal("base", listed[0].GetProperty("name").GetString());

        using (
            var wrong = await session.Client.PostAsJsonAsync(
                Api + "snapshots/restore",
                new { name = "base", confirmation = "Base" }
            )
        )
        {
            Assert.Equal(HttpStatusCode.BadRequest, wrong.StatusCode);
        }

        using (
            var missing = await session.Client.PostAsJsonAsync(
                Api + "snapshots/restore",
                new { name = "missing", confirmation = "missing" }
            )
        )
        {
            Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        }

        using (
            var restored = await session.Client.PostAsJsonAsync(
                Api + "snapshots/restore",
                new { name = "base", confirmation = "base" }
            )
        )
        {
            Assert.Equal(HttpStatusCode.NoContent, restored.StatusCode);
        }

        using (var deleted = await session.Client.DeleteAsync(Api + "snapshots"))
        {
            Assert.Equal(HttpStatusCode.UnsupportedMediaType, deleted.StatusCode);
        }

        using (
            var delete = new HttpRequestMessage(HttpMethod.Delete, Api + "snapshots")
            {
                Content = JsonContent.Create(new { name = "base" }),
            }
        )
        {
            var response = await session.Client.SendAsync(delete);
            Assert.Equal(HttpStatusCode.NoContent, response.StatusCode);
        }

        Assert.Contains("save:base", services.SnapshotCalls);
        Assert.Contains("restore:base", services.SnapshotCalls);
        Assert.Contains("delete:base", services.SnapshotCalls);
    }

    [Fact]
    public async Task Snapshots_page_renders_list_and_destructive_restore_confirmation()
    {
        var services = new LocalTestServices();
        services.Snapshots.Add(new SnapshotInfo("base", ManagementExamples.Now, 2, 1, 3, 4));
        await using var provider = new ServiceCollection()
            .AddLogging()
            .AddSingleton<ISnapshotManager>(services)
            .BuildServiceProvider();
        await using var renderer = new HtmlRenderer(
            provider,
            provider.GetRequiredService<ILoggerFactory>()
        );
        await renderer.Dispatcher.InvokeAsync(async () =>
        {
            var page = await renderer.RenderComponentAsync<Snapshots>(
                ParameterView.FromDictionary(
                    new Dictionary<string, object?>
                    {
                        [nameof(Snapshots.InitialRestoreSnapshot)] = "base",
                    }
                )
            );
            var html = page.ToHtmlString();
            Assert.Contains("Snapshots include message payloads", html, StringComparison.Ordinal);
            Assert.Contains("Saved snapshots", html, StringComparison.Ordinal);
            Assert.Contains("Restore snapshot", html, StringComparison.Ordinal);
            Assert.Contains("Destructive restore", html, StringComparison.Ordinal);
            Assert.Contains("Type base to confirm restore", html, StringComparison.Ordinal);
            Assert.Contains("Confirm restore", html, StringComparison.Ordinal);
            Assert.Contains("disabled", html, StringComparison.Ordinal);
        });
        Assert.True(SnapshotConfirmation.Matches("base", "base"));
        Assert.False(SnapshotConfirmation.Matches("base", "Base"));
        Assert.False(SnapshotConfirmation.Matches("base", ""));
        Assert.False(SnapshotConfirmation.Matches(null, null));
    }

    private static string NewInstance() => $"eh-{Guid.NewGuid():N}"[..16];

    private static async Task<LocalManagementServer> StartScopedServerAsync(
        LocalManagementServerOptions options
    )
    {
        var instance = options.Instance ?? NewInstance();
        var server = await LocalManagementServer.StartAsync(options with { Instance = instance });
        ServerInstances.Add(server, instance);
        return server;
    }

    private static LocalManagementClientOptions ClientOptions(LocalManagementServer server) =>
        new()
        {
            Instance = ServerInstances.TryGetValue(server, out var instance) ? instance : null,
            Capability = server.Capability,
            ConnectTimeout = TimeSpan.FromSeconds(2),
            RequestTimeout = TimeSpan.FromSeconds(10),
        };

    private static Task<LocalManagementServer> StartServerAsync(LocalTestServices services) =>
        StartScopedServerAsync(
            new LocalManagementServerOptions
            {
                Enabled = true,
                Reader = services,
                MaxConcurrentRequests = 16,
                RequestTimeout = TimeSpan.FromSeconds(10),
            }
        );

    private static Task<ExplorerHostServer> StartHostAsync(LocalManagementServer server) =>
        ExplorerHostServer.StartAsync(
            new ExplorerHostOptions { Port = 0, LocalManagement = ClientOptions(server) }
        );

    private static HttpClient Client(ExplorerHostServer host) =>
        new() { BaseAddress = host.Endpoint };

    private static async Task<(HttpClient Client, string Token)> SessionAsync(
        ExplorerHostServer host
    )
    {
        var client = Client(host);
        client.DefaultRequestHeaders.Add("Origin", host.Endpoint.GetLeftPart(UriPartial.Authority));
        var bootstrap = await client.GetFromJsonAsync<JsonElement>(Api + "antiforgery");
        var token = bootstrap.GetProperty("requestToken").GetString()!;
        client.DefaultRequestHeaders.Add("RequestVerificationToken", token);
        return (client, token);
    }

    private static int FreePort()
    {
        using var socket = new TcpListener(IPAddress.Loopback, 0);
        socket.Start();
        return ((IPEndPoint)socket.LocalEndpoint).Port;
    }
}
