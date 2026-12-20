---
"durable-harness": patch
---

The Claude Code adapter now forwards `x-claude-code-session-id` to the AI Gateway on `/v1/messages`, so the Gateway keeps session affinity instead of falling back to fingerprinting. Without the header, consecutive turns of one session could land on different upstreams, and each switch rewrote the whole cached prompt.