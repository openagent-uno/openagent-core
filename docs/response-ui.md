# Portable response blocks

The host connects its authorized conversation to one rendering library. Components
inherit the host theme. The runtime owns the format and output policy. Hosts
remain responsible for selecting the audience and authorizing each action and
download.

## Client contract

A client advertises `response_ui: 1` on the authenticated conversation.
An embedded host can grant the equivalent `response.ui` preference in
`ExecutionContext.scopes` and `ManagementContext.scopes`. Pass the same preferences
when reading history. All block types default to enabled on a capable surface.
Unregistered surfaces, background work and subordinate runs use ordinary content.
A caller can narrow formats with `response.disable.image`, `response.disable.video`,
`response.disable.audio`, `response.disable.file`, `response.disable.ui` or a
particular block type. Tool authors can declare `response_kind` in tool metadata.
`response.disable.ui` blocks both portable blocks and legacy `ui_view` snapshots,
including the `ui_snapshot_to_chat` tool. A client advertising only `inline_ui`
can still receive verified revisions without enabling portable blocks.
Discovery and invocation both check the output preference. Tool grants remain
separate. Never accept preferences as upload authority or resource permissions.

A completed assistant answer contains `text`, ordered `parts` and selected
`attachments`. Read the final answer through the SDK using the original run id.
Resolve files against the returned segment and current session before display.
Dismissed, revoked, missing and unavailable files must be removed from the
approved set. Omit tool previews and input attachments from that set.

Render a file once at its position in `parts`. Use the selected attachment
references to resolve those parts. On reopen, obtain a fresh authorized
answer and rebuild that set. A previously resolved URL or a tool's delivery
marker cannot authorize a download. Keep the other visible parts when a
single attachment becomes unavailable. If access to the entire conversation
is denied, discard its displayed content. See
[attachment delivery](attachments.md#choosing-a-delivery-mode) and
[document source checks](memory-access.md#sqlite-attachments).

```ts
import {orderedResponseParts} from '@openagent/response-ui'
import {mountResponse} from '@openagent/response-ui/dom'

const policy = {disabled: ['video'], allowMiniApps: false}
const parts = orderedResponseParts(answer.parts, allowedArtifactIds, policy)
for (const part of parts) {
  if (part.kind === 'text') appendText(part.text)
  if (part.kind === 'attachment') appendAuthorizedFile(part.id)
  if (part.kind === 'ui_block') {
    const unmount = mountResponse(appendHostElement(), part.block, {
      ...policy, theme, images: approvedPreviews, onAsk: insertInCurrentComposer,
    })
    onMessageRemoved(unmount)
  }
}
```

The React component `ResponseBlock` from `@openagent/response-ui/native` accepts
the same options plus `block`. Resolve package exports for browser or React Native
and provide React and, on native builds, react-native-webview. The standalone
browser bundle exposes `OAUI.mountResponse`. Call its disposer on unmount. A host
that already presents saved dashboard revisions must retain that path for
`ui_view` alongside the new portable blocks.

## Authoring

Use one short conclusion and a representation appropriate to the evidence.
For comparisons prefer a carousel with an identifying title and one action per
option. Use a list for long sequences, a table for label/value pairs, a chart for
numeric comparisons, and a gallery only with approved image identifiers.
Show map pins only for verified coordinates. A location must come from an
authorized source. A map never asks for location by itself. Omit unavailable
prices, times, ratings and images. Preserve attribution and a readable summary.
Each `ui_block` carries a version 1 `block` with a title and fallback.

```json
{
  "version": 1, "type": "places", "title": "Two stops",
  "fallback": "Duomo and Castello Sforzesco, Milan",
  "items": [
    {"title":"Duomo","lat":45.4642,"lon":9.19,"label":"More","ask":"Tell me more about the first stop"},
    {"title":"Castello Sforzesco","lat":45.47,"lon":9.179}
  ]
}
```

The public default style is `https://tiles.openfreemap.org/styles/positron`.
Allow that HTTPS origin for map connections and blob workers in the host policy.
Map requests expose the displayed area to the tile server. Use an alternate
trusted HTTPS style via `mapStyle`, or set it to `false` for the list alone.
In renderer 0.1.3, selecting a visible pin or its card preserves the fitted
view of all stops. If a manual pan or zoom moves a stop outside the padded
viewport, selecting it from the card rail brings it back into view.
Run `npm test` in `sdk/response-ui` to exercise both paths at phone width
using a local map style and the distributed browser bundle.

Keep the isolated dashboard frame's network restrictions. Preview keys refer to
attachment IDs in the same answer. Never use model-provided network or file paths.

## Actions and history

The runtime applies the current reader policy to terminal stream events,
their nested final answers and direct final-answer reads. This also applies
when the file repository and run journal use different databases. A reader
without portable UI receives the stored text alternative in order. A later
authorized reader can still recover the original blocks and attachments.

Filtering, value sorting, map selection, gallery inspection and calculations stay local.
The replay reader restores the order of text, views and selected attachments before
applying the destination's fallback. Older attachment lists also go through the
current permission check. Use an optional six-digit hex `color` for a swatch.

For changing results, set `checkedAt` to the actual source time in UTC,
for example `2026-06-01T09:20:00Z`. The reader localizes it. When a new lookup
is possible, set `refreshAsk` to a read-only request for the current conversation.
The refresh control calls the normal follow-up handler only on activation.
A receipt or historical analysis should omit this request. Keep authorized live
subscriptions on their existing view path. A portable block has no background
tool access and carries no permission to commit a transaction.

`onAsk` proposes a follow-up to the active conversation. A host may place it in
the composer or start a normal authorized turn on explicit selection. It must
check the current account, revision and applicable agent policy. Preserve the
operation id when reconciling an uncertain outcome. Never invoke an action on
mount, reconnect, page load or restoration. A saved answer is a snapshot.
For time-sensitive data request a fresh result before committing any change.

Use `form` for numeric sliders with a bounded formula. For a custom calculation
a `mini_app` may use a restricted program returning named values or positioned
rectangles. The interpreter supports numeric expressions, conditionals, local
constants and a fixed Math subset. Limits include 12 numeric inputs, 40 results,
4096 source characters, 512 evaluation steps and depth 32. It exposes no imports,
loops, DOM, devices, tool handles or network. Invalid programs show fallback
text. The serialized block limit is 32 KiB, with at most six authored blocks
per answer.

```json
{
  "version": 1, "type": "mini_app", "title": "Capacity", "fallback": "Two units of 12 seats",
  "fields": [{"label":"Units","key":"count","min":1,"max":5,"step":1,"value":2}],
  "program": "const seats=values.count*12; return [{title:'Seats',value:seats}]"
}
```

## Verification

Run `npm ci` and `npm test` from `sdk/response-ui` with Chrome installed. Build
from the Core repository so the SDK reads the same instruction schema used by
the engine. The package contains built modules and declarations. To roll back,
disable blocks in the host first, then deploy the previous reader. Keep both
the original message text and optional response block storage.
