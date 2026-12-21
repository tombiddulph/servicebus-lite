export function attach(inspector) {
    if (!inspector) return;

    inspector.addEventListener("keydown", event => {
        if (!event.target.matches('[role="tab"]')) return;
        const tabs = [...inspector.querySelectorAll('[role="tab"]:enabled')];
        const index = tabs.indexOf(event.target);
        let next;
        switch (event.key) {
            case "Home": next = tabs[0]; break;
            case "End": next = tabs.at(-1); break;
            case "ArrowLeft": next = tabs.at(index - 1); break;
            case "ArrowRight": next = tabs[(index + 1) % tabs.length]; break;
            default: return;
        }
        event.preventDefault();
        next.focus();
        next.click();
    });

    inspector.addEventListener("input", event => {
        const height = inspector.querySelector('input[type="range"]');
        const expand = inspector.querySelector('input[type="checkbox"]');
        if (event.target === expand) height.value = expand.checked ? height.max : 16;
        else if (event.target === height) expand.checked = height.value === height.max;
        else return;
        inspector.querySelector('[role="tabpanel"]').style.height = `${height.value}rem`;
    });

    inspector.addEventListener("click", async event => {
        if (!event.target.matches("[data-copy]")) return;
        const panel = inspector.querySelector('[role="tabpanel"]');
        const feedback = inspector.querySelector("[aria-live]");
        try {
            await navigator.clipboard.writeText(panel.querySelector("textarea")?.value ?? panel.innerText);
            feedback.textContent = "Copied.";
        } catch {
            feedback.textContent = "Clipboard unavailable. Select the content and copy it manually.";
        }
    });
}
