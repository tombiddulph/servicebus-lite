export function open(dialog, body) {
    dialog.addEventListener("cancel", event => {
        event.preventDefault();
        dialog.querySelector(".close").click();
    });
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
    const output = dialog.querySelector("output");
    try {
        const size = format === "Base64"
            ? atob(body).length : new Blob([body]).size;
        output.value = `${size} body bytes`;
    } catch {
        output.value = "Invalid Base64";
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
