// Resizable message grid / inspector split. Sizes are stored in rem so they
// follow browser zoom, and every stored value is range-checked on load.
const storageKey = "sbl.explorer.message-layout";
const minRem = 8;
const minGrid = 5;
const maxRem = 40;
const defaultInspector = 16;

const clamp = value => Math.min(maxRem, Math.max(minRem, value));
const rootRem = () => parseFloat(getComputedStyle(document.documentElement).fontSize) || 16;

function readLayout() {
    try {
        const saved = JSON.parse(localStorage.getItem(storageKey));
        if (!saved || typeof saved !== "object" || Array.isArray(saved)) return { grid: null, inspector: null };
        const valid = name => {
            const value = saved[name];
            return typeof value === "number" && Number.isFinite(value) && value >= (name === "grid" ? minGrid : minRem) && value <= maxRem
                ? value : null;
        };
        return { grid: valid("grid"), inspector: valid("inspector") };
    } catch {
        return { grid: null, inspector: null };
    }
}

function saveLayout(state) {
    try {
        localStorage.setItem(storageKey, JSON.stringify({ grid: state.grid, inspector: state.inspector }));
    } catch {
        // Browser storage can be unavailable; the in-memory split still works.
    }
}

function parts(workspace) {
    return {
        rows: workspace.querySelector(".message-rows"),
        splitter: workspace.querySelector(".grid-splitter"),
        range: workspace.querySelector('.inspector input[type="range"]'),
        expand: workspace.querySelector('.inspector input[type="checkbox"]')
    };
}

function sync(workspace, state) {
    const inspector = state.inspector ?? defaultInspector;
    workspace.style.setProperty("--inspector-height", `${inspector}rem`);
    if (state.grid !== null) workspace.style.setProperty("--grid-height", `${state.grid}rem`);
    const { range, expand, splitter } = parts(workspace);
    if (range && range.value !== String(inspector)) range.value = String(inspector);
    if (expand) expand.checked = inspector === maxRem;
    if (splitter) {
        splitter.setAttribute("aria-valuemin", String(minRem));
        splitter.setAttribute("aria-valuemax", String(maxRem));
        splitter.setAttribute("aria-valuenow", String(inspector));
        splitter.setAttribute("aria-valuetext", `${inspector} rem`);
    }
}

function fitGrid(workspace, state) {
    if (state.grid !== null) return;
    const rows = parts(workspace).rows;
    if (rows) state.grid = rows.clientHeight / rootRem();
}

function resize(workspace, state, inspector) {
    inspector = clamp(inspector);
    const current = state.inspector ?? defaultInspector;
    if (state.grid !== null) state.grid = Math.max(minGrid, Math.min(maxRem, state.grid - (inspector - current)));
    state.inspector = inspector;
    sync(workspace, state);
    saveLayout(state);
}

function setupSplitter(workspace, state, splitter) {
    let start = null;
    splitter.addEventListener("pointerdown", event => {
        if (event.button !== 0) return;
        fitGrid(workspace, state);
        start = { y: event.clientY, inspector: state.inspector ?? defaultInspector, grid: state.grid };
        splitter.setPointerCapture(event.pointerId);
        event.preventDefault();
    });
    splitter.addEventListener("pointermove", event => {
        if (!start || !splitter.hasPointerCapture(event.pointerId)) return;
        const delta = (start.y - event.clientY) / rootRem();
        state.inspector = clamp(Math.round((start.inspector + delta) * 10) / 10);
        if (start.grid !== null)
            state.grid = Math.max(minGrid, Math.min(maxRem, start.grid + start.inspector - state.inspector));
        sync(workspace, state);
    });
    const stop = event => {
        if (!start) return;
        if (splitter.hasPointerCapture(event.pointerId)) splitter.releasePointerCapture(event.pointerId);
        start = null;
        saveLayout(state);
    };
    splitter.addEventListener("pointerup", stop);
    splitter.addEventListener("pointercancel", stop);
    splitter.addEventListener("dblclick", () => {
        state.inspector = defaultInspector;
        state.grid = null;
        workspace.style.removeProperty("--grid-height");
        sync(workspace, state);
        saveLayout(state);
    });
    splitter.addEventListener("keydown", event => {
        const current = state.inspector ?? defaultInspector;
        const next = event.key === "ArrowUp" ? current + 1
            : event.key === "ArrowDown" ? current - 1
            : event.key === "Home" ? minRem
            : event.key === "End" ? maxRem : null;
        if (next === null) return;
        event.preventDefault();
        fitGrid(workspace, state);
        resize(workspace, state, next);
    });
}

export function reveal(element) {
    if (!element) return;
    // Opening the split shrinks the table viewport. Keep the selected row in that viewport.
    element.parentElement.querySelector(".message-rows tr:has([aria-pressed=true])")
        ?.scrollIntoView({ block: "nearest", inline: "nearest", container: "nearest" });
    element.scrollIntoView({ block: "nearest" });
}

export function attach(workspace) {
    if (!workspace) return;
    const state = workspace.messageLayout ??= readLayout();
    sync(workspace, state);

    if (!workspace.dataset.messageLayoutReady) {
        workspace.dataset.messageLayoutReady = "1";
        workspace.addEventListener("input", event => {
            if (!event.target.matches('.inspector input[type="range"], .inspector input[type="checkbox"]')) return;
            const value = event.target.type === "checkbox"
                ? (event.target.checked ? maxRem : defaultInspector)
                : event.target.valueAsNumber;
            fitGrid(workspace, state);
            resize(workspace, state, value);
        });
    }

    const splitter = parts(workspace).splitter;
    if (splitter && !splitter.dataset.splitterReady) {
        splitter.dataset.splitterReady = "1";
        setupSplitter(workspace, state, splitter);
    }
}
