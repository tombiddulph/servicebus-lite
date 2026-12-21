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
    for (const target of document.querySelectorAll("nav > a, #refresh-entities, main [data-workspace-command]")) {
        if (target.matches(":disabled") || !target.getClientRects().length) continue;
        const button = document.createElement("button");
        button.textContent = target.dataset.workspaceCommand || target.textContent;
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
    dialog.querySelector("details").open = false;
    dialog.querySelector("[data-shortcuts]").replaceChildren();
    dialog.querySelector("[data-commands]").replaceChildren();
}

function keydown(event) {
    if (event.isComposing || event.defaultPrevented) return;
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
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
    const items = [...(directory ?? dialog.querySelector(".palette-actions")).querySelectorAll("a, button:enabled")]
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
        if (next === -1) (directory ?? dialog).querySelector("input").focus();
        else items[next < 0 || next >= items.length ? items.length - 1 : next].focus();
    }
}

function syncEntities(settings) {
    const refresh = document.getElementById("entity-auto-refresh");
    if (refresh) refresh.checked = settings.refresh === "on";
    for (const time of document.querySelectorAll(".entity-view time[datetime]")) {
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
    document.addEventListener("change", event => {
        if (event.target.id !== "entity-auto-refresh") return;
        form.elements.refresh.value = event.target.checked ? "on" : "off";
        update();
    }, options);
    observer = new MutationObserver(() => syncEntities(settings));
    observer.observe(document.querySelector("main"), {
        subtree: true, childList: true, attributeFilter: ["datetime"]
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
