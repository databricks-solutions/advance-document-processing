---
name: pipeline-intake
description: Use when starting a new document or audio pipeline project with a customer's technical team (data engineer, data scientist, ML engineer) and you need to collect requirements into a validated spec.yaml - one question at a time, with the script choosing every question, conflicts found and resolved, and a playback the customer can confirm before design starts.
---

# Pipeline Intake

## Overview

`scripts/intake.py` runs the intake. It holds the question bank, the branching, the conflict
rules, and the spec. **The script decides every next question.** You do three things only:

1. Phrase the question for the person you're talking to.
2. Map their words to one allowed value, and **read it back** before you record it.
3. Record notes.

Hard rules:

- Ask only what `next` returns, in the order it returns it. Never skip a question and never
  reorder.
- Never invent options. Offer only the values the question lists.
- Never change an answer on your own. A changed answer comes from the user, through `revise`.
- Never ask for a model, parser, or chunking preference (see "Opinionated").
- Never write, fix, or convert a schema during the intake (see "Schemas and labels").
- Never guess on "don't know". Record it with `dont-know`.

Every command prints one JSON object. Errors look like `{"error": "..."}` with exit code 2: read
the message, fix the call, and try again. Values are passed as JSON (`'"csv"'`, `95`,
`'["a","b"]'`, `'{"files": 400000, "deadline": "2027-03-01"}'`).

## The loop

1. `intake.py --dir <project> init --project <name>` (add `--storage uc_volume` for a UC volume).
2. If samples were profiled, `load-profile <profile.json>`. Profiled answers arrive as drafts the
   user confirms.
3. Repeat:
   - `next` returns `{"kind": "ask" | "confirm" | "playback", ...}`.
   - `ask`: put the question to the user, map the reply, read it back, then
     `answer <id> '<json value>'`. If they can't answer, `dont-know <id>`.
   - `confirm`: show the drafted value (from profiling) and, if the user agrees, `confirm <id>`.
     If not, `revise <id>` and ask again.
   - `playback`: go to step 4.
4. `playback --text` and show it to the user as printed. Then `conflicts`. For each conflict, ask
   which side they want to change and `resolve <conflict> '<value>'`. The engine re-opens the
   affected questions: go back to `next`.
5. When a resolution needs a trade-off, `rank "<a>,<b>,<c>" "<reason>"`, using the user's order
   and their reason.
6. Show `playback --text` again after any revision. When the user is happy, `validate`, then
   `write-spec`. Fix any `issues` before G1.

A worked exchange. `next` returns `src.arrival` with the values `continuous`, `batch_schedule`,
`one_time`:

> Agent: How do files reach the landing folder: continuously, on a schedule, or once?
> User: A vendor drops a zip every night around 2am.
> Agent: I'll record that as `batch_schedule`, a scheduled batch. Right?
> User: Yes.

```
uv run skills/pipeline-intake/scripts/intake.py --dir loan-packets answer src.arrival '"batch_schedule"'
```

The output is the next question: continue from there.

## Business layer

Every business question carries provenance. After the user answers, ask where it came from, and
pass it with `answer`:

- `stakeholder_doc`: with a link or pasted excerpt as `--ref`.
- `conversation`: from a discussion with the stakeholder.
- `own_understanding`: the user's own view. The playback marks it **to confirm** with the
  stakeholder before G1.

```
intake.py answer biz.problem '"Underwriters get income fields per loan file"' --provenance stakeholder_doc --ref "UW-212"
```

## Opinionated

Users state requirements; the catalog picks the patterns. Never ask for a model, parser, or
chunking preference. If the user volunteers one, don't argue and don't adopt it:
`note preference "<their words>"`. At playback, explain what the catalog chose.

## Soft mismatches

You may notice a mismatch the script can't, for example `biz.consumers_named` against
`down.consumers`, or `biz.problem` (search) against `stage.goal` or `gold.shape`. Ask the user
about it. If they change an answer, `revise <id>` and record `note mismatch "<what and why>"`.
Never change an answer yourself.

## Don't know

"Don't know" is always fine, except on required questions (setup, `src.location`, `src.path`,
`gov.uc_only`, `gov.approvers`), where `validate` fails until they're known. Record it with
`dont-know <id>`. Don't fill in a plausible value, and don't pick a default for the user.

## Schemas and labels

The intake collects; forge designs.

- User has a schema: they point at it in any format (JSON, CSV, YAML, Pydantic, SQL DDL, or a
  pasted list): `answer stage.schema_file <path>`.
- User has part of one: run `schema-template --out <path>`, let them fill it in (blank cells are
  fine), and answer with that path.
- User has none: they describe the fields they need in their own words. Forge module 03 builds
  the schema with them from the samples.

Never write or convert a schema yourself. If they have no file to hand, `dont-know`: it becomes
an open item required before G2.

## Where the commands run

- **Claude Code, Codex** (the agent runs locally): run
  `uv run skills/pipeline-intake/scripts/intake.py --dir <project> <command>`. Pure Python, no
  dependencies to install beyond what the script imports.
- **Genie Code:** the skill is installed under `/Workspace/Users/<you>/.assistant/skills/pipeline-intake/scripts`.
  Run the script with `--dir /Volumes/<catalog>/<schema>/<volume>/intake/<project>` and
  `--storage uc_volume` on `init`. The installer for this skill is a later step.

The state lives in `<dir>/.intake/state.json`, so an interrupted intake resumes with `next`.
`write-spec` writes `<dir>/spec.yaml`.
