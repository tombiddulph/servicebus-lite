import { EditorState } from "@codemirror/state";
import { EditorView, keymap, lineNumbers } from "@codemirror/view";
import { defaultKeymap, history, historyKeymap } from "@codemirror/commands";
import { foldGutter, foldKeymap, bracketMatching, indentOnInput, HighlightStyle, syntaxHighlighting } from "@codemirror/language";
import { tags } from "@lezer/highlight";
import { json, jsonParseLinter } from "@codemirror/lang-json";
import { linter, lintKeymap } from "@codemirror/lint";
import { searchKeymap } from "@codemirror/search";

const highlighting = HighlightStyle.define([
    { tag: tags.propertyName, color: "light-dark(#1252a3, #94caff)" },
    { tag: tags.string, color: "light-dark(#006348, #83e0bc)" },
    { tag: tags.number, color: "light-dark(#92400e, #ffc986)" },
    { tag: [tags.bool, tags.null], color: "light-dark(#7332ac, #ddaaff)" }
]);

const theme = EditorView.theme({
    "&": {
        height: "100%", boxSizing: "border-box", background: "var(--canvas)", color: "var(--ink)",
        border: "1px solid #8195a5", borderRadius: ".375rem", overflow: "hidden"
    },
    "&.cm-focused": { outline: "2px solid var(--link)", outlineOffset: "-2px" },
    ".cm-scroller": { font: '.875rem/1.55 "Cascadia Code", Consolas, monospace' },
    ".cm-content": { caretColor: "var(--ink)" },
    ".cm-cursor": { borderLeftColor: "var(--ink)" },
    ".cm-gutters, .cm-panels, .cm-tooltip": {
        background: "var(--panel)", color: "var(--ink)", borderColor: "#8195a580"
    },
    ".cm-search": { padding: ".5rem" },
    ".cm-search input": { maxWidth: "90%" }
});

export function mount(parent, textarea) {
    const readonly = textarea.readOnly;
    // CodeMirror uses adopted stylesheets in a shadow root, compatible with our self-only CSP.
    const root = parent.shadowRoot ?? parent.attachShadow({ mode: "open" });
    const feedback = document.createElement("small");
    feedback.setAttribute("aria-live", "polite");
    const lint = jsonParseLinter();
    const extensions = [
        theme, json(), syntaxHighlighting(highlighting), lineNumbers(), foldGutter(), bracketMatching(),
        EditorView.contentAttributes.of({ "aria-label": "JSON body", "aria-readonly": String(readonly), tabindex: "0" }),
        keymap.of([...searchKeymap, ...foldKeymap, ...defaultKeymap]),
        readonly ? [EditorState.readOnly.of(true), EditorView.editable.of(false)] : [
            history(), indentOnInput(), keymap.of([...historyKeymap, ...lintKeymap]),
            linter(view => {
                const errors = lint(view);
                const at = errors[0]?.from;
                feedback.textContent = at === undefined ? "Valid JSON syntax" :
                    `JSON syntax error on line ${view.state.doc.lineAt(at).number}`;
                feedback.style.color = errors.length ? "light-dark(#95220e, #ffac99)" : "inherit";
                // Native parser errors can quote the payload in tooltips and diagnostics.
                return errors.map(error => ({ ...error, message: feedback.textContent }));
            }),
            EditorView.updateListener.of(update => {
                if (!update.docChanged) return;
                textarea.value = update.state.doc.toString();
                textarea.dispatchEvent(new Event("input", { bubbles: true }));
            })
        ]
    ];
    const state = () => EditorState.create({ doc: textarea.value, extensions });
    const view = new EditorView({ parent: root, state: state() });
    if (!readonly) root.append(feedback);
    if (textarea === document.activeElement) view.focus();
    return {
        focus: () => view.focus(),
        // A file or template replaces the whole draft, including undo history.
        reset: () => view.setState(state()),
        destroy() {
            view.destroy();
            feedback.remove();
        }
    };
}
