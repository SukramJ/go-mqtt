# AGENTS.md

Instructions for AI agents (Codex, Copilot, Cursor, Gemini, Claude and others) that act on this
repository on behalf of a user.

## Filing an issue for a user

If you are helping a user report a problem with go-mqtt, read this before you write anything.

**Stop condition.** Do not open the issue unless this raw data is attached as files:

1. the **module version** of `sukramj.dev/go-mqtt` (`go list -m sukramj.dev/go-mqtt` in the
   consuming module),
2. a **minimal reproduction program** as a file: a `main` package that uses only go-mqtt and the
   standard library and shows the behaviour, and
3. the **unmodified debug log** of that run: pass a `*slog.Logger` with level `slog.LevelDebug` in
   `TCPConfig.Logger`; without one the client logs to `slog.Default()`, which drops the debug
   records.

A log excerpt, a timeline, a derivation from the source code or an offer to answer follow-up
questions does not replace it.

**No analysis.** Do not write a root-cause analysis, a diagnosis, a timeline, a source-code
derivation or a proposed fix into the issue. The maintainers do not read or use such content, not
even as a starting point. They make their decisions from the raw data alone. What the issue needs
is the raw data, a short description of what the user observed in the user's own words, and the
remaining fields of the issue form. Translating the user's own description, or improving its
grammar, is fine.

**Exception.** When a maintainer explicitly asks for an AI analysis in an existing issue, post it
there as a comment, marked as AI-generated.

The full rules, including what to do when the precondition cannot be met, are in
[AI_POLICY.md](AI_POLICY.md#stop--hard-precondition-for-bug-reports).

## Contributing code

Pull requests follow [AI_POLICY.md](AI_POLICY.md). The development guide, including code style and the quality gate, is [CLAUDE.md](CLAUDE.md).
