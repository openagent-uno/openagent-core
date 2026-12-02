# Conversation model options

The host can call `SessionControl.chat_catalog` with its enabled language
model rows after authorizing a catalog read. Native subscription connections
read the live catalog using the credential associated with that connection.
Codex discovery uses the current released Codex protocol version and preserves
provider model descriptions and service-tier labels. Claude discovery reads
each advertised effort level. An absent value produces no option.

The returned catalog can include live models absent from registration. These
are available only through explicit conversation pins and never enter automatic
routing or delegation. Every option is represented by an opaque model reference.
Hosts can use `SessionControl.model_row` and `pin_model` to validate and persist it
with their existing session authority checks.

The runtime revalidates the selected model and options on the exact connection,
checks the configured budget, and forwards the selected values to the provider.
Connections with several eligible credentials expose no shared entitlement
catalog. A scoped selection stays on its account when the provider is unavailable.
