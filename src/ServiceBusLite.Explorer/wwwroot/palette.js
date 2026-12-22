const prefix = "sbl.explorer.";
let dialog, controller, observer, current, favourites, recent;

function read(key, fallback) {
    try {
        return JSON.parse(localStorage.getItem(prefix + key)) ?? fallback;
    } catch {
        return fallback;
    }
}

function save(key, value) {
    try {
        localStorage.setItem(prefix + key, JSON.stringify(value));
    } catch {
        dialog.querySelector("[role=status]").hidden = false;
    }
}

function bookmarks(key) {
    const items = read(key, []);
    if (!Array.isArray(items)) return [];
    return items.filter(item => item && ["Queue", "Topic", "Subscription"].includes(item.kind)
        && typeof item.name === "string" && typeof item.instanceId === "string"
        && (item.kind !== "Subscription" || typeof item.topic === "string" && typeof item.parent === "string"))
        .map(({ kind, name, instanceId, topic, parent }) => ({ kind, name, instanceId, topic, parent }));
}

function shortcut(item) {
    const query = new URLSearchParams();
    if (item.kind === "Subscription") {
        query.set("topic", item.topic);
        query.set("parent", item.parent);
    }
    query.set(item.kind.toLowerCase(), item.name);
    query.set("instance", item.instanceId);
    const link = document.createElement("a");
    link.href = "entities?" + query;
    link.textContent = `${item.kind}: ${item.topic ? item.topic + " / " : ""}${item.name}`;
    return link;
}

function renderShortcuts() {
    const host = dialog.querySelector("[data-shortcuts]");
    host.replaceChildren();
    function update(items) {
        favourites = items;
        save("favourites", favourites);
        renderShortcuts();
        (host.querySelector("button:not([hidden])") ?? dialog.querySelector("input")).focus();
    }
    if (current && !favourites.some(item => item.instanceId === current.instanceId)) {
        const add = document.createElement("button");
        add.textContent = "Add to favourites";
        add.onclick = () => update([current, ...favourites]);
        host.append(add);
    }
    for (const [title, items] of [["Favourites", favourites], ["Recent", recent]]) {
        if (!items.length) continue;
        const group = document.createElement("div");
        group.setAttribute("role", "group");
        group.setAttribute("aria-label", title);
        const heading = document.createElement("h2");
        heading.textContent = title;
        group.append(heading);
        for (const item of items) {
            const link = shortcut(item);
            group.append(link);
            if (items === favourites) {
                const remove = document.createElement("button");
                remove.textContent = "Remove";
                remove.setAttribute("aria-label", `Remove from favourites: ${link.textContent}`);
                remove.onclick = () => update(favourites.filter(f => f.instanceId !== item.instanceId));
                group.append(remove);
            }
        }
        host.append(group);
    }
    filter();
}

export function visit(entity) {
    dialog.close();
    current = entity;
    if (!entity) return;
    recent = [entity, ...recent.filter(item => item.instanceId !== entity.instanceId)].slice(0, 10);
    save("recent", recent);
}

function filter() {
    const term = dialog.querySelector("input").value.trim().toLowerCase();
    for (const item of dialog.querySelectorAll("[data-commands] button, [data-shortcuts] > button, [data-shortcuts] a")) {
        item.hidden = !item.textContent.toLowerCase().includes(term);
        if (item.matches("a") && item.nextElementSibling?.matches("button"))
            item.nextElementSibling.hidden = item.hidden;
    }
    for (const group of dialog.querySelectorAll("[role=group]"))
        group.hidden = !group.querySelector("a:not([hidden])");
}

function open() {
    if (document.querySelector("dialog[open]")) return;
    reset();
    const actions = dialog.querySelector("[data-commands]");
    actions.replaceChildren();
    // Features opt in on the actual button or link, keeping its own disabled state and handler.
    for (const target of document.querySelectorAll("#sidebar nav > a, #refresh-entities, main [data-workspace-command]")) {
        if (target.matches(":disabled") || (!target.closest("#sidebar") && !target.getClientRects().length)) continue;
        const button = document.createElement("button");
        button.textContent = target.dataset.workspaceCommand || target.ariaLabel || target.textContent;
        button.onclick = () => {
            dialog.close();
            if (target.isConnected) target.click();
        };
        actions.append(button);
    }
    renderShortcuts();
    dialog.showModal();
}

function reset() {
    // The browser can deliver the previous close event after a quick Ctrl+K reopen.
    if (dialog.open) return;
    const search = dialog.querySelector("input");
    if (search.value) {
        search.value = "";
        search.dispatchEvent(new Event("input", { bubbles: true }));
    }
    for (const section of dialog.querySelectorAll(":scope > details")) section.open = false;
    dialog.querySelector("[data-shortcuts]").replaceChildren();
    dialog.querySelector("[data-commands]").replaceChildren();
}

function keydown(event) {
    if (event.isComposing || event.defaultPrevented) return;
    if (document.querySelector("dialog[open]:not(.palette)") || event.target.closest("sbl-json")) return;
    if ((event.ctrlKey || event.metaKey) && !event.shiftKey && !event.altKey && event.key.toLowerCase() === "k") {
        event.preventDefault();
        if (!event.repeat) dialog.open ? dialog.close() : open();
        return;
    }
    const directory = event.target.closest(".directory");
    if (!directory && !(dialog.open && event.target.closest(".palette-actions, input[type=search]"))) return;
    if (dialog.open && event.key === "Escape") {
        event.preventDefault();
        dialog.close();
        return;
    }
    if (!["Enter", "ArrowDown", "ArrowUp"].includes(event.key)) return;
    const term = dialog.querySelector("input").value;
    const items = [...(directory?.querySelector(".tree") ?? dialog.querySelector(".palette-actions")).querySelectorAll("a, button:enabled")]
        .filter(item => item.getClientRects().length &&
            (item.closest(".palette-results")?.dataset.search ?? term) === term);
    if (!items.length) return;
    const index = items.indexOf(event.target);
    if (event.key === "Enter" && index < 0 && !directory) {
        event.preventDefault();
        items[0].click();
    } else if (event.key === "ArrowDown" || event.key === "ArrowUp") {
        event.preventDefault();
        const next = index + (event.key === "ArrowDown" ? 1 : -1);
        if (next === -1) (directory ?? dialog).querySelector("input[type=search]").focus();
        else items[next < 0 || next >= items.length ? items.length - 1 : next].focus();
    }
}

function syncEntities(settings) {
    const refresh = document.getElementById("entity-auto-refresh");
    if (refresh) refresh.checked = settings.refresh === "on";
    for (const time of document.querySelectorAll(".count-meta time[datetime]")) {
        const date = new Date(time.dateTime);
        if (Number.isNaN(date.getTime())) continue;
        const value = settings.time === "Local"
            ? date.toLocaleTimeString(undefined, { timeZoneName: "short" })
            : date.toISOString().slice(11, 19) + " UTC";
        if (time.textContent !== value) {
            // Keep Blazor's separate timestamp and suffix nodes in place for subsequent refreshes.
            time.firstChild.data = value;
            if (time.lastChild !== time.firstChild) time.lastChild.data = "";
        }
    }
}

function apply(settings) {
    const root = document.documentElement;
    root.dataset.theme = settings.theme;
    root.dataset.density = settings.density;
    root.style.setProperty("--directory-width", `${settings.width}rem`);
    const divider = document.getElementById("sidebar-divider");
    divider.ariaValueNow = settings.width;
    divider.ariaValueText = `${settings.width} rem`;
    syncEntities(settings);
}

export function attach(trigger, element) {
    detach();
    dialog = element;
    current = null;
    controller = new AbortController();
    const options = { signal: controller.signal };
    favourites = bookmarks("favourites");
    recent = bookmarks("recent");
    const form = dialog.querySelector(".palette-settings");
    const saved = read("preferences", {});
    for (const field of form.elements) {
        const value = saved[field.name];
        if (field.type === "range" || [...field.options].some(o => o.value === value)) {
            if (typeof value === "string") field.value = value;
        }
    }
    let settings = Object.fromEntries(new FormData(form));
    apply(settings);
    function update() {
        settings = Object.fromEntries(new FormData(form));
        apply(settings);
        save("preferences", settings);
    }
    form.addEventListener("input", update, options);
    attachWorkspace(form, update, options);
    document.addEventListener("change", event => {
        if (event.target.id !== "entity-auto-refresh") return;
        form.elements.refresh.value = event.target.checked ? "on" : "off";
        update();
    }, options);
    let activeTab;
    observer = new MutationObserver(() => {
        syncEntities(settings);
        const tab = document.querySelector(".workspace-tab[aria-current]");
        if (tab && tab !== activeTab) tab.scrollIntoView({ block: "nearest", inline: "nearest" });
        activeTab = tab;
    });
    observer.observe(document.querySelector(".workbench"), {
        subtree: true, childList: true, attributeFilter: ["datetime", "aria-current"]
    });
    dialog.querySelector("input").addEventListener("input", filter, options);
    dialog.addEventListener("close", reset, options);
    dialog.addEventListener("click", event => {
        if (event.target.closest("a")) dialog.close();
    }, options);
    trigger.addEventListener("click", open, options);
    document.addEventListener("keydown", keydown, options);
    return Number(settings.size);
}

export function detach() {
    controller?.abort();
    observer?.disconnect();
}

function attachWorkspace(form, update, options) {
    const workspace = document.querySelector(".workbench");
    const toggle = document.getElementById("toggle-directory");
    toggle.disabled = false;
    document.getElementById("toggle-theme").disabled = false;
    const narrow = matchMedia("(max-width: 48rem)");
    function syncSidebar() {
        toggle.ariaExpanded = narrow.matches ? workspace.hasAttribute("data-browse") : !workspace.hasAttribute("data-collapsed");
    }
    function closeMobile() {
        workspace.removeAttribute("data-browse");
        syncSidebar();
    }
    toggle.addEventListener("click", () => {
        workspace.toggleAttribute(narrow.matches ? "data-browse" : "data-collapsed");
        syncSidebar();
        if (narrow.matches && workspace.hasAttribute("data-browse")) document.querySelector(".directory input[type=search]")?.focus();
    }, options);
    narrow.addEventListener("change", closeMobile, options);
    syncSidebar();
    document.addEventListener("click", event => {
        if (event.target.closest("a[href], .skip")) closeMobile();
        const copy = event.target.closest("[data-copy-connection]");
        if (copy) copyText(copy.closest(".sdk-examples").querySelector("pre code").textContent);
    }, options);
    document.getElementById("toggle-theme").addEventListener("click", () => {
        const dark = form.elements.theme.value === "Dark" ||
            (form.elements.theme.value === "System" && matchMedia("(prefers-color-scheme: dark)").matches);
        form.elements.theme.value = dark ? "Light" : "Dark";
        update();
    }, options);

    const divider = document.getElementById("sidebar-divider");
    const width = form.elements.width;
    const resize = value => {
        // The existing range enforces both the step and the stored width bounds.
        width.value = value;
        apply(Object.fromEntries(new FormData(form)));
    };
    divider.addEventListener("pointerdown", event => {
        if (event.button === 0) divider.setPointerCapture(event.pointerId);
    }, options);
    divider.addEventListener("pointermove", event => {
        if (divider.hasPointerCapture(event.pointerId))
            resize(event.clientX / parseFloat(getComputedStyle(document.documentElement).fontSize));
    }, options);
    divider.addEventListener("lostpointercapture", update, options);
    divider.addEventListener("dblclick", () => { resize(width.defaultValue); update(); }, options);
    divider.addEventListener("keydown", event => {
        if (event.key === "ArrowRight") width.stepUp();
        else if (event.key === "ArrowLeft") width.stepDown();
        else if (event.key === "Home") width.value = width.min;
        else if (event.key === "End") width.value = width.max;
        else return;
        event.preventDefault();
        update();
    }, options);

    document.addEventListener("keydown", event => {
        if (event.defaultPrevented || event.isComposing || event.repeat || document.querySelector("dialog[open]")) return;
        if (event.key === "Escape" && workspace.hasAttribute("data-browse")) {
            closeMobile();
            toggle.focus();
            return;
        }
        if (event.key === "ContextMenu" || (event.shiftKey && event.key === "F10")) return showContext(event);
        if (event.target.closest("input, textarea, select, sbl-json, [contenteditable]")) return;
        if (event.shiftKey) return;
        if ((event.ctrlKey || event.metaKey) && !event.altKey && event.key.toLowerCase() === "b") {
            event.preventDefault();
            toggle.click();
        } else if (event.key === "/" && !event.ctrlKey && !event.metaKey && !event.altKey) {
            event.preventDefault();
            if (toggle.ariaExpanded !== "true") toggle.click();
            document.querySelector(".directory input[type=search]")?.select();
        } else if (event.altKey && !event.ctrlKey && !event.metaKey) {
            let action;
            if (event.code === "KeyR") action = document.getElementById("refresh-messages");
            if (event.code === "KeyW") action = document.querySelector(".workspace-tab[aria-current] > button:last-child");
            if (/^Digit[1-9]$/.test(event.code))
                action = document.querySelectorAll(".workspace-tab > :first-child")[Number(event.code.at(-1)) - 1];
            if (action?.getClientRects().length) {
                event.preventDefault();
                action.click();
            }
        } else if (event.ctrlKey && !event.altKey && event.key === "Enter") {
            const compose = document.querySelector(".entity-summary .primary[data-workspace-command]");
            if (compose?.getClientRects().length) {
                event.preventDefault();
                compose.focus();
                compose.click();
            }
        }
    }, options);
    document.addEventListener("contextmenu", showContext, options);
    const menu = document.querySelector(".context-actions");
    menu.addEventListener("click", event => {
        if (event.target === menu) menu.close();
    }, options);
    menu.addEventListener("keydown", event => {
        const items = [...menu.querySelectorAll("button")];
        const index = items.indexOf(event.target);
        if (event.key === "ArrowDown") items[(index + 1) % items.length].focus();
        else if (event.key === "ArrowUp") items.at(index - 1).focus();
        else return;
        event.preventDefault();
    }, options);
    menu.addEventListener("close", () => { if (!menu.open) menu.replaceChildren(); }, options);
}

let feedbackTimer;
async function copyText(value) {
    const feedback = document.getElementById("workspace-feedback");
    try {
        await navigator.clipboard.writeText(value);
        feedback.textContent = "Copied.";
    } catch {
        feedback.textContent = "Clipboard unavailable. Select and copy the text manually.";
    }
    clearTimeout(feedbackTimer);
    feedbackTimer = setTimeout(() => feedback.textContent = "", 3000);
}

function showContext(event) {
    if (document.querySelector("dialog[open]")) return;
    const entity = event.target.closest(".directory .entity-link");
    const row = event.target.closest(".message-workspace .message-rows tbody tr");
    const inspect = row?.querySelector("button[aria-pressed]");
    const target = entity ?? inspect;
    if (!target) return;
    event.preventDefault();
    target.focus({ preventScroll: true });
    const menu = document.querySelector(".context-actions");
    menu.replaceChildren();
    function add(label, run) {
        const button = document.createElement("button");
        button.textContent = label;
        button.onclick = () => {
            menu.close();
            if (target.isConnected) run();
        };
        menu.append(button);
    }
    if (entity) {
        const query = new URL(entity.href).searchParams;
        add("Open entity", () => entity.click());
        if (query.has("queue") || query.has("subscription")) {
            add("Peek dead letters", () => {
                if (document.querySelector(".workbench[data-browse]")) document.getElementById("toggle-directory").click();
                Blazor.navigateTo(entity.href + "&subqueue=DeadLetter");
            });
        }
        add("Copy entity name", () => copyText(entity.textContent.trim()));
    } else {
        add("Inspect message", () => inspect.click());
        add("Copy sequence number", () => copyText(inspect.textContent.trim()));
        if (row.dataset.messageId) add("Copy message ID", () => copyText(row.dataset.messageId));
        if (inspect.ariaPressed === "true") {
            const copy = document.querySelector(".message-actions [data-send-copy]");
            if (copy) add("Send a copy", () => {
                if (copy.isConnected && inspect.ariaPressed === "true") copy.click();
            });
        }
    }
    menu.showModal();
    const rect = target.getBoundingClientRect();
    const x = event.type === "keydown" ? rect.left : event.clientX;
    const y = event.type === "keydown" ? rect.bottom : event.clientY;
    menu.style.marginLeft = `${Math.max(0, Math.min(x, innerWidth - menu.offsetWidth - 6))}px`;
    menu.style.marginTop = `${Math.max(0, Math.min(y, innerHeight - menu.offsetHeight - 6))}px`;
}
