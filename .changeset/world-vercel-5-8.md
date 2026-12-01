---
"durable-harness": patch
---

Require `@workflow/world-vercel` 5.8.1, with `@workflow/world` 5.4.1 and `@workflow/utils` 5.1.1, for send-and-hold with the queue client's claim fixes.

Keep folded run-ahead deliveries leased until their submission and replacement wake are durable, propagate fallback enqueue failures to regular callers, and forward explicit consumer-group overrides through every agent factory.
