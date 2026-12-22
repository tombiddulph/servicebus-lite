export function open(dialog, body) {
    dialog.addEventListener("cancel", event => {
        event.preventDefault();
        dialog.querySelector(".close").click();
    });
    // Arrow, Home and End belong to the tablist, not the page scroller.
    dialog.querySelector(".tabs").addEventListener("keydown", event => {
        if (["ArrowRight", "ArrowLeft", "Home", "End"].includes(event.key)) event.preventDefault();
    });
    // Capture so the shortcut wins over CodeMirror's own Enter handling, but never
    // inside its search panel. The clicked buttons keep every server-side guard.
    dialog.addEventListener("keydown", event => {
        if (event.repeat || event.isComposing || event.keyCode === 229 || event.defaultPrevented) return;
        if (dialog.querySelector("sbl-json")?.shadowRoot?.querySelector(".cm-search")) return;
        if (event.ctrlKey && !event.shiftKey && !event.altKey && !event.metaKey && event.key === "Enter") {
            const send = dialog.querySelector('button[aria-keyshortcuts="Control+Enter"]:enabled');
            if (!send) return;
            event.preventDefault();
            event.stopPropagation();
            // Focusing commits an @bind field's pending change before the click.
            send.focus();
            send.click();
        } else if (event.altKey && event.shiftKey && !event.ctrlKey && !event.metaKey
            && event.key.toLowerCase() === "f") {
            const format = dialog.querySelector('button[aria-keyshortcuts="Alt+Shift+F"]:enabled');
            if (!format?.getClientRects().length) return;
            event.preventDefault();
            event.stopPropagation();
            format.click();
        }
    }, true);
    const editor = dialog.querySelector("textarea");
    function markDirty(event) {
        if (!event.target.closest("sbl-json")) dialog.dirty = true;
    }
    dialog.addEventListener("input", markDirty);
    dialog.addEventListener("change", markDirty);
    editor.addEventListener("input", () => {
        editor.original = null;
        measure(dialog);
    });
    dialog.querySelector(".format").addEventListener("change", () => measure(dialog));
    setBody(dialog, body);
    dialog.showModal();
    dialog.querySelector("sbl-json")?.editor?.focus();
}

export function close(dialog) {
    dialog.close();
}

export function edited(dialog) {
    return !!dialog.dirty;
}

export function setBody(dialog, body, format) {
    const editor = dialog.querySelector("textarea");
    // Textareas normalize CRLF. Preserve unedited file and delivery bytes.
    editor.original = editor.value = body;
    dialog.querySelector("sbl-json")?.editor?.reset();
    measure(dialog, format);
}

function text(dialog) {
    const editor = dialog.querySelector("textarea");
    return editor.original ?? editor.value;
}

function measure(dialog, format = dialog.querySelector(".format").value) {
    const body = text(dialog);
    const output = dialog.querySelector(".body-size");
    if (!output) return;
    try {
        const size = format === "Base64"
            ? atob(body).length : new Blob([body]).size;
        output.textContent = `${size} body bytes`;
    } catch {
        output.textContent = "Invalid Base64";
    }
}

// An unedited file or copy is already on the server. Empty edits need no stream.
export function editedLength(dialog) {
    const editor = dialog.querySelector("textarea");
    return editor.original == null ? editor.value.length : null;
}

export function readBody(dialog) {
    return new Blob([text(dialog)]);
}

export async function download(stream, dialog) {
    const file = new Blob([await stream.arrayBuffer()], { type: "application/json" });
    const link = document.createElement("a");
    link.href = URL.createObjectURL(file);
    link.download = "message-template.json";
    try {
        link.click();
        dialog.dirty = false;
    } finally {
        URL.revokeObjectURL(link.href);
    }
}
