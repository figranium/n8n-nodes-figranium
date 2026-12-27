# Changelog

## [0.8.0] — planned for Browsers v1

- Remove the Schedule resource: schedule administration requires a workspace session, not an API key. Use an n8n Schedule Trigger followed by Execute Task, or configure scheduling in the Figranium workspace. Previously saved Schedule operations fail with migration guidance.
- Validate task IDs before constructing API paths.
- Clarify Cloud execution queues and scope requirements; self-hosted execution returns results.
- Regenerate package output and qualify against Browsers v1.

See the GitHub releases for previous versions.
