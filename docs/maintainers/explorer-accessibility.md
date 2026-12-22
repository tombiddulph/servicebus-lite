# Explorer accessibility checks

Run against a disposable local broker seeded with `samples/Config.json`, synthetic messages, and no competing consumers, starting at `/$explorer/`.

## Automated Chromium tests

Follow the [browser test setup](../../tests/ServiceBusLite.UI.Tests/README.md), then run the accessibility and receive subset in the same shell:

```powershell
dotnet test $project -c Release --no-build --artifacts-path $artifacts `
  --results-directory "$work/results" --filter 'FullyQualifiedName~Accessibility|FullyQualifiedName~ReceiveTests'
```

What the automated suite covers:

- [`AccessibilityTests.cs`](../../tests/ServiceBusLite.UI.Tests/AccessibilityTests.cs) — Tab, Shift+Tab, and arrow navigation, browser Back/Forward history, keyboard send/inspect/settle, destructive cancellation, and WebSocket drops during a pending receive with an open draft (confirming SDK delivery count stays `1`).
- [`ReceiveTests.cs`](../../tests/ServiceBusLite.UI.Tests/ReceiveTests.cs) — Short-lock expiry with renewal enabled and a competing receiver.
- [`AccessibilityRenderingTests.cs`](../../tests/ServiceBusLite.UI.Tests/AccessibilityRenderingTests.cs) — ARIA snapshots for backlog headers, count links, inspector tabs, forced-colours selection underline, responsive layouts (1280×800, 640×400, 320×200, and 2× root font size), non-occluded composer controls, and WCAG 1.4.3 (≥ 4.5:1) contrast in light and dark modes.

**Current status:** Automated headless checks pass; one historical flake timed out waiting for **Send message** to regain focus after discarding a draft on reconnect—verify that transition explicitly during manual testing.

## Manual keyboard and screen-reader checklist

Automated runs do not cover NVDA/VoiceOver speech, OS shortcuts, native contrast themes, visual contrast, or real browser zoom. Record build, OS, browser, screen reader, theme, zoom, viewport, focused element, and spoken output for any failure. Test NVDA (Edge/Chrome) and VoiceOver (Safari) in both focus and browse modes.

- [ ] **Skip link and live updates:** Tab to **Skip to content** → Enter moves focus to main content. On Overview with auto-refresh on, focus `orders` and send an external message; through two 30 s refreshes, focus stays on the link, active count announces with queue name, and no spurious timestamp/count interruptions fire.
- [ ] **Directory and history:** On **Entities**, press **/** to focus **Find an entity**, navigate with Up/Down, press Enter on `orders`, and confirm Back/Forward restore the queue and heading.
- [ ] **Tabs, context menu, and splitters:** Open a second entity; test **Alt+1**, **Alt+2**, and **Alt+W** (active tab, selection, focus). Press **Shift+F10** on a sequence and dismiss with Escape. Operate both splitters with arrow keys.
- [ ] **Inspection and list refresh:** Enable list refresh and select **Inspect 1** on a queue with one message; verify pressed state, sequence, delivery state, and headers. Mutate counts externally and confirm focus and selection survive refresh. Use **Skip to inspector**, navigate tabs with arrows/Home/End, and adjust **Pane height** with arrows.
- [ ] **Send composer:** Open **Send message**; confirm dialog name, initial body focus, tab navigation (Left/Right/Home/End), draft persistence, byte count, and focus trap (Tab/Shift+Tab). Trigger invalid JSON, hear the error, fix without losing input, send once, and press Escape to return focus to the opener. Confirm unsaved-edit warnings are clear.
- [ ] **Destructive confirmations:** Choose **Receive and delete** in **Receive messages**; verify the warning names target and consequence, **Cancel** gets initial focus, and Enter cancels cleanly leaving messages intact. Repeat for list deletion review and confirm via Peek.
- [ ] **Disconnect recovery:** Start a 30 s peek-lock receive on an empty queue, open a draft, toggle offline then online. Confirm the connection dialog announces the drop and blocks commands. After recovery, press Escape → **Keep editing**, then Escape → **Discard draft** and verify focus returns to **Send message**. Confirm an external SDK receive gets delivery count `1`. On a short-lock queue, disconnect with renewal on and confirm renewal stops, expiry is textual, stale completion fails, and redelivery works.
- [ ] **Themes, zoom, and narrow viewports:** Repeat across **Ctrl+K → Workspace preferences** (System light/dark, Light, Dark), **Navigation width** arrow resizing, Windows contrast themes, 200%/400% browser zoom, and 320 px width. Confirm visible focus, non-colour cues, local table scroll, and unoccluded controls.
