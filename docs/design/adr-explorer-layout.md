# ADR: Explorer workspace layout

## Decision

Adopt **Option A (stacked workspace)**: a VS Code-style resizable, collapsible entity sidebar on the left, entity tabs at the top, a full-width message grid stacked above a resizable message inspector, and a tabbed send drawer on the right.

## Context

Explorer must present wide message grids and structured JSON bodies legibly on desktop screens while degrading cleanly to 320 px viewports with predictable keyboard navigation.

## Options considered

### Option A — Stacked workspace (chosen)

- **Layout:** Slim header (`⌘K`, theme, help) → collapsible entity tree on the left → entity tabs, toolbar, message grid, and drag/arrow-resizable inspector stacked in the main pane → right-hand tabbed send drawer.
- **Rationale:** Gives the message table and JSON inspector full width beside the directory, minimising horizontal scrolling and JSON wrapping. Keeps a linear Tab order (**Skip to content** → actions → filters → rows → inspector tabs) and restores focus when closing the send drawer.
- **Narrow screens (320 px):** Sidebar opens as an overlay sheet, inspector and drawer use full-width panels, and wide tables scroll locally.

### Option B — Split panes (rejected)

Placed the grid and inspector side by side with a centred send modal. Rejected because it halved grid width, cramped JSON inspection, added a second horizontal scroll area, and required a separate accordion layout at 320 px.

## Consequences

- Keeps keyboard navigation, non-consuming peek defaults, and destructive confirmations straightforward across all viewport widths.
- See [management UI](../management-ui.md) for shortcuts and [accessibility checks](../maintainers/explorer-accessibility.md) for keyboard and screen-reader verification.
