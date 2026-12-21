export async function download(stream) {
    const blob = new Blob([await stream.arrayBuffer()], { type: "application/json" });
    const link = document.createElement("a");
    link.href = URL.createObjectURL(blob);
    link.download = "messages.json";
    try {
        link.click();
    } finally {
        URL.revokeObjectURL(link.href);
    }
}
