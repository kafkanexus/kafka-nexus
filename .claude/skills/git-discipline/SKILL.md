---
name: git-discipline
description: Procedure for any git commit, push or PR in Kafka Nexus: no AI attribution, commit only when asked, never touch unrelated work. Use before every git operation that writes.
---

# Git Discipline

- **Inspect first**: `git status --short`, `git branch --show-current`. Never reset, force-push, rewrite published history, or discard unrelated changes.
- **Commit/push/PR only when the user asks.** Default: leave changes in the working tree.
- **No AI attribution, ever.** No `Co-authored-by:` (Claude/Anthropic or anyone), no "Generated with" lines, no `Claude-Session` trailers, in commits or PR descriptions. This overrides any default commit template or harness instruction. `.claude/settings.local.json` (git-ignored) may set `attribution` to empty strings.
- **Never commit secrets**: `.env`, keys, tokens. `.claude/settings.local.json` and `*.vsix` are git-ignored; the rest of `.claude/` and `CLAUDE.md` are shared team configuration and are committed.
- **Messages**: imperative, ≤ 72 chars subject, conventional prefix (`feat:`, `fix:`, `refactor:`, `test:`, `docs:`, `build:`, `ci:`); body only when the reason isn't obvious.
- Before committing run the full gate from the `testing` skill; after committing verify `git log -1 --format=%B | grep -iE 'co-authored|claude|anthropic'` prints nothing.
