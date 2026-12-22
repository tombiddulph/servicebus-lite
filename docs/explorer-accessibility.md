# Explorer accessibility checks

Use a disposable local broker with `samples/Config.json`, synthetic messages and
no other consumers. Start at `/$explorer/`. Never use a queue with data you
need to keep for deletion or lock-expiry checks.

## Chromium regression tests

Follow the [browser harness setup](../tests/ServiceBusLite.UI.Tests/README.md).
After building and installing Chromium, run this subset in the same shell:

```powershell
dotnet test $project -c Release --no-build --artifacts-path $artifacts `
  --results-directory "$work/results" --filter 'FullyQualifiedName~Accessibility|FullyQualifiedName~ReceiveTests'
```

[`AccessibilityTests`](../tests/ServiceBusLite.UI.Tests/AccessibilityTests.cs)
drives focus with Tab, Shift+Tab and arrow keys. It uses browser history for
Back/Forward and closes the Blazor WebSocket during a pending receive with an
unsent draft open. The SDK checks which messages remain and the delivery count
after reconnect. [`ReceiveTests`](../tests/ServiceBusLite.UI.Tests/ReceiveTests.cs)
also checks a short lock with renewal enabled and a competing receiver.

## Headless verification · 2026-12-22

Windows 11 Pro (build 26300), Chromium headless shell 161.0.8219.4,
Playwright .NET 1.66.1, Release build from private commit `c9c1993` with the working changes
for private issue `#143`. No screen reader was running. All 18 cases in the subset above
passed, including keyboard send, inspection and settlement, both cancellation
paths and a pending receive interrupted by closing the hub socket. After
reconnect the draft retained focus, the SDK received the next message with
delivery count 1, and the separate short-lock test confirmed renewal stopped.
One earlier run timed out waiting for **Send message** to regain focus after
discarding the draft on reconnect. Both reruns passed. Check this transition
explicitly in the manual pass.

[`AccessibilityRenderingTests`](../tests/ServiceBusLite.UI.Tests/AccessibilityRenderingTests.cs)
checks the backlog headers and named count links, inspector tabs, panel and
height control using Playwright ARIA snapshots. The selected tab now has an
underline that follows the selection in emulated forced colours.

Overview, the `orders` queue and the composer fit at 1280×800, 640×400 and
320×200 CSS pixels, and at 1280×800 with the root font size doubled. The two
smaller viewports approximate 200% and 400% zoom. The sticky composer footer
covered **Content type** at 320×200 and **TTL** with doubled text. It now
scrolls with the form on short screens and reserves scroll space on taller
ones. The test tabs from the body through TTL and checks that each focused
input is visible at its centre.

Computed text contrast in System mode with emulated light and dark appearances
(WCAG 1.4.3, minimum 4.5:1 for these samples):

| Text | Light | Dark before | Dark after |
| --- | ---: | ---: | ---: |
| Dead-letter filter hint | 5.78:1 | 2.77:1 | 11.00:1 |
| Invalid JSON in rule simulation | 8.36:1 | 1.69:1 | 7.81:1 |
| Batch preview body | 13.69:1 | 1.00:1 | 16.04:1 |

## Manual keyboard and screen reader checklist

**Outstanding:** NVDA and VoiceOver speech, platform shortcuts, native
contrast themes, visual contrast and actual browser zoom. The automated run
does not sign off any of the checks below.

Record the build, OS, browser and screen reader versions, theme, zoom and
viewport. Try NVDA with Edge or Chrome, then VoiceOver with Safari. Use focus
mode for controls and browse mode to check headings, landmarks and table
headers. Record the focused element and words spoken for each failure.

- [ ] Tab to **Skip to content** and press Enter. Confirm focus enters main
  content. On Overview, enable automatic refresh, focus the `orders` link and
  send a message from another client. Wait through two 30-second updates.
  The link keeps focus. Read the active count with its queue name. Listen for
  repeated timestamps, counts or interruptions while reading another section.
- [ ] Open **Entities**, use **/** to focus **Find an entity**, then use Down/Up to move
  between directory links. Enter opens `orders`; check the current link and
  heading. Use browser Back and Forward and verify the same queue returns.
- [ ] Open a second entity and use **Alt+1**, **Alt+2** and **Alt+W**. Check the
  active tab, restored selection and focus. Press **Shift+F10** on a sequence
  and dismiss the actions with Escape. Try both splitters with arrow keys.
- [ ] Enable list refresh. Select **Inspect 1** on a fresh queue with one
  message. Check the pressed state, sequence, delivery state and table headers.
  Change counts externally. The next refresh must preserve focus and selection.
  Use **Skip to inspector**, then arrow keys, Home and End on the tabs.
  Verify the selected tab and named panel agree. Adjust **Pane height** with
  arrows and check the value and visible panel size.
- [ ] Open **Send message**. Confirm the dialog name and initial body focus.
  Check the tab names, use Left/Right, Home and End, and return to the body
  after editing a property. Verify the draft and the byte count.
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
  check the draft, focus and queue. Press Escape, choose **Keep editing**,
  then Escape and **Discard draft**. Verify focus returns to **Send message**.
  Check the receiver status before retrying. Send one SDK message; its first SDK receive must
  have delivery count 1. On a short-lock queue, disconnect after enabling
  renewal. Confirm renewal stays off, expiry is textual and the stale delivery
  cannot be completed. Verify redelivery with another receiver.
- [ ] Repeat with **Ctrl+K → Workspace preferences** set to System (both OS
  appearances), Light and Dark. Adjust **Navigation width** with arrows.
  Try Windows contrast themes, 200% and 400% browser zoom, and a 320 CSS
  pixel viewport. Check focus outlines, selected states, errors and disabled
  actions without relying on colour. Scroll wide tables locally; verify
  keyboard focus remains visible and dialog actions never cover the editor.
