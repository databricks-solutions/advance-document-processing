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
`'["a","b"]'`, `'{"files": 400000, "deadline": "2027-03-01"}'`). Text and path answers can also
be passed as typed: `2025` or `true` stays text for a text question.

## The loop

Define the script path once: `INTAKE=<skill dir>/scripts/intake.py` (for example
`skills/pipeline-intake/scripts/intake.py`). Run it as `uv run $INTAKE --dir <project> <command>`.

1. `uv run $INTAKE --dir <project> init --project <name>` (add `--storage uc_volume` for a UC
   volume). It pins the forge release the factory installer recorded in `factory.json` next to this
   skill (its output shows `forge_release`); `--forge-release <tag>` pins another known release.
2. If samples were profiled, `load-profile <profile.json>`. Profiled answers arrive as drafts the
   user confirms.
3. Repeat:
   - `next` returns `{"kind": "ask" | "confirm" | "playback", ...}`. An `ask` or `confirm` payload
     has `id`, `ask` (the question), `why` (say it if the user asks), `type`, `options` (each with
     a `value` and a `label`), `units`, `fields`, `prefilled`, `evidence`, and
     `provenance_required`.
   - `ask`: put the question to the user, map the reply to one allowed value, read it back using
     the option **labels**, then `answer <id> '<json value>'`. If they can't answer, `dont-know <id>`.
   - `confirm`: the value is a draft from profiling. Show `prefilled` and `evidence`; if the user
     agrees, `confirm <id>`. If not, `revise <id>` and ask again.
   - `playback`: go to step 4.
4. `playback --text` and show it to the user as printed. Then `conflicts`. For each conflict, ask
   which side they want to change, and offer only the labels in that conflict's `resolutions`.
   Call `resolve <conflict> '<resolution value>'` with the matching `value`. The engine re-opens the
   affected questions: go back to `next`.
5. `resolve` returns `ranking_required`. When it is true, ask the user to order the three goals
   and give a reason, then `rank "accuracy,freshness,throughput" "<reason>"`: exactly those three
   factors, in the user's order.
6. Show `playback --text` again after any revision. `validate`: if `ready` is false, resolve every
   item in `issues`. `write-spec` always writes the file, so check `ready` and `issues` (in its
   output or from `validate`) first. Only then ask the requester to approve the spec: that
   approval is gate G1, the go-ahead to start design.
7. After G1, hand off to forge: `handoff --forge-release <tag>` (the tag is optional once the
   project pins one; `--workdir <dir>` when forge runs elsewhere). It writes
   `<workdir>/factory-inputs.json` and copies the provided schema next to it. Show the user its
   output: `passed` are the answers forge will confirm instead of asking; `not_passed` lists every
   answer forge has no input for, by section (kept in the spec, not lost); `gaps` and `open_items`
   are what forge won't do. It refuses when the spec is older than the answers (run `write-spec`),
   and when the spec needs personal or payment data masked but forge can't mask: say so plainly,
   and rerun with `--accept-gaps` only if the requester accepts unmasked data in the tables. Then
   start forge in that workdir. If its `warnings` say the project's forge pin differs from the
   installed one, tell the user: install that forge release, or start a new project.

`revise <id>` marks that answer and everything depending on it as stale; `next` then re-asks them.

Worked exchange. `next` returns `id: src.arrival`, `ask: "How do new files arrive?"`, and options
`one_time` ("One-time load"), `batch_schedule` ("In batches on a schedule"), `continuous`
("Continuously, as they are produced"):

> Agent: How do new files arrive: a one-time load, in batches on a schedule, or continuously?
> User: A vendor drops a zip every night around 2am.
> Agent: I'll record that as "In batches on a schedule". Right?
> User: Yes.

```
uv run $INTAKE --dir loan-packets answer src.arrival '"batch_schedule"'
```

Quantity or object answers use the `units` and `fields` from the payload. For
`biz.freshness_sla` (user: "within a day". Read back: "Ready within 24 hours of arrival. Right?"):

```
uv run $INTAKE --dir loan-packets answer biz.freshness_sla '{"value": 24, "unit": "hours"}' --provenance conversation
```

A `confirm` payload for a profiled draft: `prefilled: "packet"`, `evidence: "38% of sample files
contain more than one document type"`. Read it out ("Profiling found that 38% of the sample files
mix document types. Is that right?"); on yes, `confirm prof.layout`.

## Business layer

When `provenance_required` is true, ask where the answer came from and pass `--provenance` with
the kind **the user states**. Never pick one for them. Only the three kinds below are accepted,
and `--provenance` is rejected on a question that doesn't ask for it.

- `stakeholder_doc`: also pass `--ref` with the link or pasted excerpt. Without `--ref` the
  answer is rejected, so ask for it.
- `conversation`: from a discussion with the stakeholder.
- `own_understanding`: the user's own view. It is marked **to confirm** and listed in the
  playback as something to check with the stakeholder before G1.

```
uv run $INTAKE --dir loan-packets answer biz.problem '"Underwriters get income fields per loan file"' --provenance stakeholder_doc --ref "UW-212"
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

"Don't know" is fine on every question except the required ones: `proj.name`, `proj.workspace`,
`src.location`, `src.path`, `gov.uc_only`, `gov.approvers`. On those, `dont-know` is rejected with
an error. Don't work around it: stay on the question and help the user find the answer. For all
others, record it with `dont-know <id>`. Don't fill in a plausible value, and don't pick a default
for the user.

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

- **Claude Code, Codex** (the agent runs locally): `INTAKE=skills/pipeline-intake/scripts/intake.py`,
  then `uv run $INTAKE --dir <project> <command>`. The script needs `pyyaml` and `jsonschema`;
  it declares them inline, so `uv run` installs them, also outside this repo.
- **Genie Code:** the skill is installed at
  `/Workspace/Users/<you>/.assistant/skills/pipeline-intake/scripts` (or
  `/Workspace/.assistant/skills/...` when an admin installs it for the workspace). Run each command
  in a `%sh` cell, or with `subprocess`:
  `python /Workspace/Users/<you>/.assistant/skills/pipeline-intake/scripts/intake.py --dir /Volumes/<catalog>/<schema>/<volume>/intake/<project> <command>`.
  Pass `--storage uc_volume` on `init`. If the environment lacks `pyyaml` or `jsonschema`, run
  `%pip install pyyaml jsonschema` first.

The state lives in `<dir>/.intake/state.json`, so an interrupted intake resumes with `next`.
`write-spec` writes `<dir>/spec.yaml`.
