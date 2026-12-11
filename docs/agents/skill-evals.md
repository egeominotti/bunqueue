# Skill Trigger Evals (agents)

Whether an agent loads the right [Agent Skill](./README.md#skills) for a request depends
on one line: the `description` in the skill's frontmatter. This page documents how that
line is measured with real agent CLIs, what each runner records, and when to re-run
trigger evaluations. The runner is
[scripts/agents/run-skill-evals.ts](../../scripts/agents/run-skill-evals.ts); the
queries are the `trigger_queries` of each `.agents/skills/<name>/evals/evals.json`,
whose shape [test/agent-skills.test.ts](../../test/agent-skills.test.ts) checks. Index:
[docs/agents/README.md](./README.md).

## Run

```bash
bun scripts/agents/run-skill-evals.ts --dry-run                # planned commands, runs nothing
bun scripts/agents/run-skill-evals.ts --limit 0                # discovery check only
bun scripts/agents/run-skill-evals.ts --skill bunqueue-dev     # one skill, 18 sessions
bun scripts/agents/run-skill-evals.ts                          # every skill, Claude Code
bun scripts/agents/run-skill-evals.ts --agent codex --limit 3  # 3 + 3 queries per skill
```

| Option | Meaning |
| --- | --- |
| `--agent claude\|codex\|gemini` | the CLI to drive (default `claude`) |
| `--skill <name>` | only this skill's queries; repeatable |
| `--limit <n>` | at most `n` should-trigger and `n` should-not queries per skill; `0` runs the discovery check only |
| `--concurrency <n>` | parallel sessions (default 3) |
| `--max-turns <n>` | Claude Code turn cap per session (default 2) |
| `--timeout <seconds>` | wall-clock cap per session (default 240) |
| `--dry-run` | print the planned commands and exit |

`SKILL_EVALS_CLAUDE_BIN`, `SKILL_EVALS_CODEX_BIN` and `SKILL_EVALS_GEMINI_BIN` replace
the launcher (for example `"mise exec node@24.21.0 -- gemini"` when the shim of the
active Node version does not provide the CLI).

Each query runs in a fresh headless session started from the repository root. The
runner prints one line per session, a per-skill summary and every miss and false
trigger, and writes `artifacts/skill-evals/<timestamp>/report.json` (git-ignored) with
the agent version, the exact session command, the discovery result, every description
as measured, the summary and every outcome, plus the raw event stream of each session
under `sessions/`. `report.json` also records `interrupted` (signal name or
`null`) and `launchErrors` (launcher/spawn failures). The runner exits `143` on
`SIGTERM`, `130` on `SIGINT`, and `1` when discovery is invalid (`!discovery.valid`,
including a skill that should be listed but is not), when any `launchErrors`
occur, or when five sessions in a row fail (it stops scheduling sessions at that
point).

Report fields per skill: `shouldTrigger.hit/total`, `shouldNot.fired/total`, `readOnly`
(see the Claude Code signal below), `insteadOnMiss` (which skills loaded on a miss,
`none` when no skill did), `loadedOnOtherSkillsQueries` (loads of this skill during the
other skills' queries, legitimate or not) and `errors`. A session with status `error`
never reached an answer (authentication, rate limit, crash) and is excluded from every
rate; a `timeout` session is scored on what it loaded before the cap.

## Sessions are read-only

Discovery is a prerequisite: a failed, timed-out or incomplete discovery produces
a report and schedules no subscription sessions. Explicit-only skills may be
absent by their Codex policy. Session deadlines cover the owned process tree;
termination escalates when a CLI ignores SIGTERM or descendants keep its pipes
open. Codex loading is scored only for successful completed command events that
identify the canonical skill in this checkout; stale same-name user copies and
failed reads do not count.

SIGTERM/SIGINT cancels active process groups and prevents further scheduling,
records the interruption and exits 143/130. Interrupted outcomes are excluded
from hit/miss rates. Termination uses a 100 ms grace before KILL. Process ownership
is implemented in `scripts/agents/skill-eval-process.ts`; CLI event and canonical
path handling are in `scripts/agents/skill-eval-agents.ts`. Shell-quoted and
backslash-escaped paths inside the current checkout retain their identity.

| Agent | Session command | Why it cannot change the repository or prompt |
| --- | --- | --- |
| Claude Code | `claude -p <query> --output-format stream-json --verbose --permission-mode plan --max-turns 2 --permission-prompts none --strict-mcp-config --tools Skill,Read,Grep,Glob --setting-sources project --no-session-persistence` | plan mode, no `Bash`, `Edit` or `Write` tool, and anything that would prompt is denied |
| Codex | `codex exec --json --sandbox read-only --ephemeral --ignore-user-config -c approval_policy="never" <query>` | read-only sandbox; the user config, which may widen the sandbox, is ignored |
| Gemini CLI | `gemini -p <query> -o stream-json --approval-mode plan --skip-trust` | plan mode is read-only |

The runner compares `git status --porcelain` before and after and records
`treeChanged` (concurrent worktree edits outside the runner can flip this flag).

Claude Code sessions load the project settings only (`--setting-sources project`), no
MCP servers, and no auto-memory (`CLAUDE_CODE_DISABLE_AUTO_MEMORY=1`), so personal
plugins cannot bias triggering. Codex and Gemini CLI cannot be isolated the same
way: both also list user-level skills in `~/.agents/skills`.

## Detection signal per agent

- **Claude Code** (verified). A trigger is an `assistant` event whose content holds a
  `tool_use` block named `Skill`; `input.skill` is the skill. A `Read` of
  `<skill>/SKILL.md` is recorded separately as `read` and never scored because the
  stream cannot distinguish consultation from a post-`Grep` hit. A session is complete
  when its `result` event has subtype `success` or `error_max_turns`. Discovery reads
  the `skills` array of the `system`/`init` event and kills the process at that event.
- **Codex** (verified). Codex has no skill tool: it lists each skill with a path and
  reads the file with a shell command. A trigger is a successful completed
  `command_execution` item naming this checkout's canonical `<skill>/SKILL.md` (a
  successful `grep` over that file counts too). There is no turn cap, so the window is
  the whole session. Discovery runs `codex debug prompt-input x` without a model call;
  skills with `allow_implicit_invocation: false` in `agents/openai.yaml` are reported
  as explicit-only and skipped.
- **Gemini CLI** (discovery verified, trigger signal unverified live). Discovery runs
  `gemini skills list` with `GEMINI_CLI_TRUST_WORKSPACE=true` (untrusted folders hide
  project skills). The parser matches `tool_use` stream events with
  `tool_name: "activate_skill"` and `parameters.name`. Unauthenticated runs exit `41`
  and are reported as errors, never as misses.

## Cost guard

Every session spends the owner's subscription (typically ~12-13 s and ~$0.31 list-price
equivalent per 2-turn Claude Code session; Codex has no turn cap and consumes
significantly more input tokens per session).

- Run each Claude Code query once: a full run is 18 sessions per skill.
- After a description change, re-run only the skills whose description or queries
  changed (`--skill`), not the whole set.
- For Codex and Gemini CLI, run the discovery check (`--limit 0`, no model call) and at
  most `--limit 3`.
- To tell noise from a real effect, repeat the one query a few times rather than the
  whole set: `--dry-run` prints its exact command.
- Read the first ten session lines. A systematic failure is a runner or login problem:
  stop and fix it instead of spending sessions.

## Known limits

- One run per query is noisy; a difference of one query out of nine between two runs is
  not evidence on its own. Repeat borderline queries before acting on them.
- Nine queries per class give a resolution of 11 percentage points, and the queries are
  authored alongside the descriptions.
- The Claude Code window is two turns while Codex evaluates the whole session (and sees
  user-level skills in `~/.agents/skills`), so rates across agents are not directly
  comparable.
- A trigger is the CLI-specific loading signal described above, not proof that the agent
  followed the skill. The output scenarios (`evals` in `evals.json`) are not run by this
  script.
- No hard thresholds are enforced. As a working rule, investigate any skill below 7/9
  should-trigger hits, and any should-not query that fires again when repeated.

## When to re-run

- After any change to a `description` line: that skill, plus the skills its
  description names or that share its trigger words.
- After adding or removing a skill: the new skill, plus one full Claude Code run,
  because every listing changes.
- After changing `trigger_queries`: that skill.
- After a major version of an agent CLI: the discovery check (`--limit 0`) for all
  three, then `--limit 3`, since the event format this script reads can change.
- When Gemini CLI is authenticated on the measuring machine: `--agent gemini --limit 3`,
  to confirm the trigger signal before any rate is quoted.

Record the date, the agent versions and the exact counts in the session evidence; never
quote a rounded or estimated figure.
