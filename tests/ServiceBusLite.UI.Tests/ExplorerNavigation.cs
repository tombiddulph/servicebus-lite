using Microsoft.Playwright;

namespace ServiceBusLite.UI.Tests;

internal static class ExplorerNavigation
{
    public static Task OpenExplorerAsync(this IPage page, string url) =>
        NavigateAsync(page, () => page.GotoAsync(url));

    public static Task ReloadExplorerAsync(this IPage page) =>
        NavigateAsync(page, () => page.ReloadAsync());

    private static async Task NavigateAsync(IPage page, Func<Task<IResponse?>> navigate)
    {
        // Creating a Docker bridge can interrupt Chromium's pending loopback requests.
        // Navigation still completes if blazor.web.js fails, leaving only the inert prerender.
        var interrupted = false;
        void OnFailed(object? sender, IRequest request)
        {
            if (request.ResourceType is "script" or "stylesheet" && request.Failure == "net::ERR_NETWORK_CHANGED")
            {
                interrupted = true;
            }
        }

        page.RequestFailed += OnFailed;
        try
        {
            await navigate();
        }
        finally
        {
            page.RequestFailed -= OnFailed;
        }

        // Retry the document once, before the workflow can interact with it.
        if (interrupted)
        {
            await page.ReloadAsync();
        }
    }
}
