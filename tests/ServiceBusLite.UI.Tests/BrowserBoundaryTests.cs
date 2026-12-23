using Azure.Messaging.ServiceBus;
using ServiceBusLite.Native.Administration;
using Xunit;
using Xunit.Abstractions;

namespace ServiceBusLite.UI.Tests;

public sealed class BrowserBoundaryTests(ITestOutputHelper output)
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public Task Another_loopback_site_cannot_submit_commands_or_read_data(bool sqlite) =>
        BrowserBroker.RunAsync(output, sqlite, async broker =>
        {
            var page = broker.Page;
            await page.GotoAsync("/health");
            var api = new Uri(new Uri(page.Url), "/$explorer/api/v1/");
            var request = await page.EvaluateAsync<string>("""
                async api => {
                    const { items } = await (await fetch(api + 'entities?kind=Queue')).json();
                    const { requestToken } = await (await fetch(api + 'antiforgery')).json();
                    const body = JSON.stringify({ destination: items[0].id, body: 'AA==' });
                    const result = await fetch(api + 'send', {method: 'POST', body,
                        headers: {'Content-Type': 'application/json', RequestVerificationToken: requestToken}});
                    if (!result.ok) throw Error(`Control send failed (${result.status})`);
                    return JSON.stringify({ body, requestToken });
                }
                """, api.AbsoluteUri);
            await using var second = await NativeAdministrationServer.StartAsync(isReady: () => true,
                prometheusEnabled: false);
            await page.GotoAsync(new Uri(second.Endpoint, "/health").AbsoluteUri);
            var blocked = await page.EvaluateAsync<bool[]>("""
                async ([api, input]) => {
                    const {body, requestToken} = JSON.parse(input);
                    const reject = (url, init) =>
                        fetch(api + url, { credentials: 'include', ...init }).then(() => false, () => true);
                    return Promise.all([
                        reject('namespace'),
                        reject('send', { method: 'POST', body }),
                        ...['POST send', 'POST cancel-scheduled', 'POST preview-routing', 'POST search',
                            'POST receive', 'POST receive-deferred', 'POST settle', 'POST redrive',
                            'POST preview-redrive', 'POST redrive-batch',
                            'POST preview-removal', 'POST remove', 'POST entities', 'PUT entity', 'DELETE entity',
                            'POST rules', 'PUT rule', 'DELETE rule'].map(route => {
                                const [method, path] = route.split(' ');
                                return reject(path, {method, body,
                                    headers: {'Content-Type': 'application/json', RequestVerificationToken: requestToken}});
                            })
                    ]);
                }
                """, new[] { api.AbsoluteUri, request });
            Assert.All(blocked, Assert.True);
            await using var receiver = broker.Client.CreateReceiver("orders");
            var control = Assert.Single(await receiver.PeekMessagesAsync(10));
            Assert.Equal(new byte[] { 0 }, control.Body.ToArray());
        });
}
