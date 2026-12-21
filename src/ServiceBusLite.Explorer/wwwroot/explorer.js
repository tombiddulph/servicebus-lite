const dialog = document.getElementById("components-reconnect-modal");
function refreshEntities() {
    document.getElementById("refresh-entities")?.click();
}
setInterval(() => {
    if (!document.hidden && !dialog.open && document.getElementById("entity-auto-refresh")?.checked)
        refreshEntities();
}, 15000);
dialog.addEventListener("cancel", event => event.preventDefault());
dialog.addEventListener("components-reconnect-state-changed", ({ detail: { state } }) => {
    if (state === "hide") {
        dialog.close();
        refreshEntities();
        document.getElementById("refresh-messages")?.click();
        return;
    }
    document.getElementById("connection-state").textContent =
        state === "show" || state === "retrying"
            ? "Connection lost. Reconnecting…"
            : "Unable to reconnect. Reload to start a new session.";
    if (!dialog.open) dialog.showModal();
});
for (const button of document.querySelectorAll("#components-reconnect-modal button, #blazor-error-ui button")) {
    button.addEventListener("click", () => location.reload());
}
