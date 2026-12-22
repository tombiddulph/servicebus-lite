# Explorer workspace layouts

Two proposals for [#156](https://github.com/tombiddulph/servicebus-lite/issues/156)
show the same synthetic `orders` queue with sequence 42 selected. The desktop
sketches include the send dialog; the underlying queue stays inactive until it closes.

## Observations and targets

At 1440×950 the original page used 1088px of width and the Messages section
started at y=746px. With the first styling and layout changes in #166, the page
uses 1376px and Messages starts at y=422px. At 1366×768 the first row ends
near y=690px. These Chromium measurements used `orders`, the default density,
the receiver closed and nine synthetic messages for the row check. At 320px
the page and send dialog fit horizontally, but the directory still pushes
Messages below the fold. Collapsible navigation is tracked in #157.

## Selected layout

The interactive comparison for [#153](https://github.com/tombiddulph/servicebus-lite/issues/153)
selected a VS Code-inspired version of A: a resizable directory, entity tabs,
the inspector below the grid and a tabbed send drawer. The local development
warning stays visible below the workspace. At 320px the sidebar toggles over
the workspace and the message table scrolls horizontally within its pane.
In Chromium with the default directory width and density, the Messages
section starts at y=181px on a 1440×950 screen. With twelve synthetic
messages at 1366×768, the table starts at y=331px.
See [workspace controls and shortcuts](management-ui.md#navigate-the-workspace).

## A · Stacked workspace

Slim header, entity sidebar, stacked resizable grid/inspector, grouped secondary controls, right send drawer.

```text
┌────────────────────────────────────────────────────────────────┐
│ SBL Explorer · local only      ⌘K  Theme  Help          48px   │
├────────┬───────────────────────────────────┬───────────────────┤
│ Find…  │ orders · Queue  12 active · 1 DLQ  │ Send message     │
│ Queues │ [Peek ▾][Receive][Search…]  More   │ Body: JSON ▾     │
│  orders│ ┌───────────────────────────────┐ │ {"id":102,        │
│ Topics │ │ 42 order-97 created 1         │ │  "qty": 2}        │
│  events│ │ 43 order-98 created 1         │ │ Type     TTL      │
│ DLQ  1 │ │ ── drag: grid 8–40rem ──      │ │ [Send][Preview]   │
│        │ └───────────────────────────────┘ │                   │
│        │ 42 [Body] JSON ▾ [==]  { … }      │                   │
├────────┴───────────────────────────────────┴───────────────────┤
│ Filters · Columns · Saved views · Search and export · Delete   │
└────────────────────────────────────────────────────────────────┘
```

At 320px the sidebar, inspector and drawer become full-width sheets:

```text
┌─────────────────────────┐
│ SBL · orders  ⌘K   ☰    │
│ [Peek][Receive][Send]   │
│ 42 order-97 …           │
│ 42 Body JSON ▾          │
│ { "orderId": 97 }       │
│ Filters ▾ · Search ▾    │
└─────────────────────────┘
```

## B · Split panes

Wide header, grid and inspector side by side, send as a centred modal.

```text
┌──────────────────────────────────────────────────────────────┐
│ Service Bus Lite  Overview Entities Dead letters …  ⌘K  48px │
├────────┬─────────────────────────────┬───────────────────────┤
│ Find…  │ orders · Queue              │ Inspector             │
│ Queues │ 12 active · 1 DLQ           │ 42 [Body][System]     │
│  orders│ [Peek ▾][Receive][Send]     │ View: JSON ▾          │
│        │ ┌─────────────────────────┐ │ { "orderId": 97,      │
│        │ │ 42 order-97 created 1   │ │   "total": 31.5 }     │
│        │ └─────────────────────────┘ │ Height [====------]   │
└──────────────────────────────────────────────────────────────┘
  ┌─ Send message · orders ────────────────── Close ┐
  │ … body, properties, schedule, preview, send …   │
  └─────────────────────────────────────────────────┘
```

At 320px B uses A's single column; inspector tabs become an accordion and send fills the viewport.

## Comparison

| | A · Stacked | B · Split |
| --- | --- | --- |
| Messages at 1440×950 | Full space beside the directory | ~55%; horizontal scroll |
| JSON inspector | Full table width, resizable height | Narrow pane, more wrapping |
| 320px | Sheets | Accordion tabs |

## Keyboard order (A)

**Skip to content** bypasses the header and directory. Continue through queue
actions, filters, rows and inspector tabs. **Send message** moves focus to
the body. Escape closes search first, then requests confirmation for unsent
changes. Closing the drawer restores focus to the initiating button.

## Implementation cost

A keeps `MessageGrid` and `MessageInspector` in their current reading order
and reuses `MessageComposer`. It needs a keyboard-operable splitter and a
collapsible directory. B also requires moving the inspector, managing two
horizontal scroll areas, changing the send dialog and retesting focus across
the pane and accordion layouts.

## Recommendation

Choose A for the table width and simpler keyboard order. Retain the local
security warning, non-consuming peek and explicit destructive confirmations.
Verify keyboard access, native zoom and screen reader behaviour using the
[accessibility checklist](explorer-accessibility.md).
