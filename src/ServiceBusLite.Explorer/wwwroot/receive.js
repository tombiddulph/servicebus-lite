export function watch(panel) {
    const dialog = document.getElementById("components-reconnect-modal");
    function connectionChanged({ detail: { state } }) {
        if (state === "hide") panel.querySelector("[data-reconnected]")?.click();
    }
    dialog.addEventListener("components-reconnect-state-changed", connectionChanged);
    // Only a connected browser can drive countdowns, extend a wait or request renewal.
    const timer = setInterval(() => {
        if (!panel.isConnected) {
            clearInterval(timer);
            dialog.removeEventListener("components-reconnect-state-changed", connectionChanged);
        } else if (!dialog.open) {
            panel.querySelector("[data-tick]:enabled")?.click();
        }
    }, 500);
}
