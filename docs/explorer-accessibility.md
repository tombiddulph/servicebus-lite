# Explorer accessibility checks

Use a disposable local broker with `samples/Config.json`, synthetic messages and
no other consumers. Start at `/$explorer/`. Never use a queue with data you
need to keep for deletion or lock-expiry checks.

## Chromium regression tests

Follow the [browser harness setup](../tests/ServiceBusLite.UI.Tests/README.md).
After building and installing Chromium, run this subset in the same shell:

```powershell
dotnet test $project -c Release --no-build --artifacts-path $artifacts `
  --results-directory "$work/results" --filter 'FullyQualifiedName~AccessibilityTests|FullyQualifiedName~ReceiveTests'
```

[`AccessibilityTests`](../tests/ServiceBusLite.UI.Tests/AccessibilityTests.cs)
drives focus with Tab, Shift+Tab and arrow keys. It uses browser history for
Back/Forward and closes the Blazor WebSocket during a pending receive with an
unsent draft open. The SDK checks which messages remain and the delivery count
after reconnect. [`ReceiveTests`](../tests/ServiceBusLite.UI.Tests/ReceiveTests.cs)
also checks a short lock with renewal enabled and a competing receiver.

## Manual keyboard and screen reader checklist

Record the build, OS, browser and screen reader versions, theme, zoom and
viewport. Try NVDA with Edge or Chrome, then VoiceOver with Safari. Use focus
mode for controls and browse mode to check headings, landmarks and table
headers. Record the focused element and words spoken for each failure.

- [ ] Tab to **Skip to content** and press Enter. Confirm focus enters main
  content. On Overview, enable automatic refresh, focus the `orders` link and
  send a message from another client. Wait through two 30-second updates.
  The link keeps focus. Read the active count with its queue name. Listen for
  repeated timestamps, counts or interruptions while reading another section.
- [ ] Open **Entities**, tab to **Find an entity**, then use Down/Up to move
  between directory links. Enter opens `orders`; check the current link and
  heading. Use browser Back and Forward and verify the same queue returns.
- [ ] Enable list refresh. Select **Inspect 1** on a fresh queue with one
  message. Check the pressed state, sequence, delivery state and table headers.
  Change counts externally. The next refresh must preserve focus and selection.
  Use **Skip to inspector**, then arrow keys, Home and End on the tabs.
  Verify the selected tab and named panel agree. Adjust **Pane height** with
  arrows and check the value and visible panel size.
- [ ] Open **Send message**. Confirm the dialog name and initial body focus.
  Tab in both directions; focus stays inside. Try invalid JSON, hear the error
  and correct it without losing input. Send once, hear the result and press
  Escape. Focus returns to the opener. Check that leaving with unsaved edits
  makes the risk of losing them clear.
- [ ] In **Receive messages**, choose **Receive and delete**. Check the
  warning names the target and consequence. Cancel must have initial focus;
  Enter must cancel, restore focus and leave the message available. Repeat
  for a deletion review in the message list. Use Peek to confirm no deletion.
- [ ] Start a 30-second peek-lock receive on an empty queue. Open a draft.
  Switch the browser offline briefly, then online. Verify the connection
  dialog announces the interruption and blocks commands. After recovery,
  check the draft, focus and queue. Close the draft and check the receiver
  status before retrying. Send one SDK message; its first SDK receive must
  have delivery count 1. On a short-lock queue, disconnect after enabling
  renewal. Confirm renewal stays off, expiry is textual and the stale delivery
  cannot be completed. Verify redelivery with another receiver.
- [ ] Repeat with **Ctrl+K → Workspace preferences** set to System (both OS
  appearances), Light and Dark. Adjust **Navigation width** with arrows.
  Try Windows contrast themes, 200% and 400% browser zoom, and a 320 CSS
  pixel viewport. Check focus outlines, selected states, errors and disabled
  actions without relying on colour. Scroll wide tables locally; verify
  keyboard focus remains visible and dialog actions never cover the editor.

Browser assertions cover focus, roles, text and layout. Actual speech, visual
contrast, platform shortcuts and browser zoom require the manual pass.
