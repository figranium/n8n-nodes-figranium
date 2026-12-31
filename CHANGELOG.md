# Changelog

## [0.8.1]

- Rename the node to Figranium Browsers in the n8n editor without changing its package, node, or credential identifiers.

## [0.8.0] — planned for Browsers v1

- Remove the Schedule resource: schedule administration requires a workspace session, not an API key. Use an n8n Schedule Trigger followed by Execute Task, or configure scheduling in the Figranium workspace. Previously saved Schedule operations fail with migration guidance.
- Validate task IDs before constructing API paths.
- Clarify scoped API-key requirements for listing, managing and executing Tasks.
- Regenerate package output and qualify against Browsers v1.

See the GitHub releases for previous versions.
