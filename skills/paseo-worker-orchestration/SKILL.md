---
name: paseo-worker-orchestration
description: Delegate one independent task in the current Paseo Worker workspace and retrieve the direct child's result using native Worker tools.
---

# Paseo Worker orchestration

Use this Skill when `create_agent` and `get_agent_result` are available in your current session. If either tool is missing, do the work in the current session.

1. Choose one independent task. Give the child a short `title` and an `initialPrompt` that names the task, its limits, and the result to report. Call `create_agent` and retain the returned `agentId`. The child runs in the same workspace with your provider and approval settings.
2. Continue work that does not depend on the child. Call `get_agent_result` with the child's `agentId` when you need its result. If the child is still running, return to other work rather than polling. If it needs approval, leave that decision to the user.
3. Check the child's result against the task before relying on it. If `truncated` is true, treat the result as partial.
