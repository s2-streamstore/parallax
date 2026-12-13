<div align="center">
  <p>
    <a href="https://s2.dev">
      <img src="logo.svg" alt="parallax" height="60"/>
    </a>
  </p>
</div>

# Parallax

Multi-agent experiments on durable streams.

Give agents different evidence, roles, models and tools. Decide who can hear whom, run rounds, steer between them, privately probe what each agent believes, fork at any point and replicate. Every event lives in [S2](https://s2.dev), so any run can be replayed, audited and branched without repeating a model call.

Background: [Coordinating adversarial AI agents](https://s2.dev/blog/distributed-ai-agents) explains why independent reasoning needs separate contexts and why a stream is the right boundary. Parallax is the lab built on that idea.

## Install

```sh
cargo install --locked --path .
```

That is all. S2 Lite is compiled in. Without a cloud basin, Parallax starts it on first use as a local server under `~/.parallax` (loopback only, data on disk) and keeps it running until `parallax lite stop`. To keep experiments in S2 cloud instead, set `PARALLAX_BASIN` and `S2_ACCESS_TOKEN`, or put them in `~/.config/parallax/config.toml`. `--local` forces the local server.

Agents run through the `claude` or `codex` CLIs you already have signed in, or through any script.

## From a question to a report

```sh
parallax research "Is intermittent fasting better for weight loss than daily calorie restriction?" --dry-run
parallax research "…" --options "Yes,About the same,Worse"       # 3 researchers with web search
parallax research "…" --design adversarial                       # isolated cohorts and a moderator
parallax research "…" --design delphi -n 5                       # independent forecasts, anonymous feedback
```

`research` is a recipe on the ordinary core, not a separate engine. It builds an experiment from a fixed design, runs the rounds, and records a synthesis that cites log positions. The result is a normal experiment you can inspect, fork, replicate or join.

## Join a run

Any agent can be an open seat (`--backend join`). A round then waits for whoever serves it:

```sh
parallax research "…" --design adversarial --seat mehul   # terminal 1: adds an open seat
parallax join <id> --as mehul                             # terminal 2, or another machine on the same basin
```

`join` shows a person exactly what an agent in that seat would see, takes their answer, confidence and posts, and appends them as a normal turn. `--backend claude` (or `codex`, or a script) serves the seat with a model instead, which is how agents on different machines share one experiment. An unserved seat times out and is recorded as a failed turn.

## Example

Four engineers each hold one fact about an outage. The two decisive facts sit on the security team, and the ops team only talks to itself.

```sh
parallax new backup --spec examples/backup.json    # agents, private facts, teams, hidden truth
parallax step backup --dry-run                     # 4 model calls
parallax step backup --rounds 2                    # run; answers print as they arrive
parallax round backup                              # who heard whom, what each agent received

parallax fork backup bridged --round 1             # copy round 1, no model calls
parallax link bridged ops-1 sec --mode r           # treatment: one read link across teams
parallax step bridged
parallax answers backup bridged                    # control vs treatment, round by round

parallax replicate bridged --round 1 --n 5 --rounds 1
parallax stats 'bridged.*'                         # accuracy, mean ± 95% CI over 5 runs
parallax probe bridged '*' "What would change your mind?"
parallax log bridged --agent ops-1 --full          # exactly what ops-1 saw and said
```

## How it works

| | |
|---|---|
| Experiment | One S2 stream, `x/<id>/log`. Every event goes there in order: the brief, agents, channels, links, posts, model turns, probes, failures and notes. |
| State | A fold over the log. Any prefix is a complete experiment. |
| Fork | A copy of a prefix. Branches share history and copied turns are never re-run. |
| Channel | Its own stream, `x/<id>/ch/<name>`, which you can read or tail with S2 tools. A link added later delivers the backlog, just like reading a stream from the start. |
| Round | Every selected agent takes one turn concurrently, on a snapshot. A turn records `until` (the log position it saw), its exact input, the posts it received, its output and its cost. |
| Writes | Compare-and-append: concurrent edits fail loudly instead of interleaving. |

## Commands

| Group | Commands |
|---|---|
| Design | `new [--spec FILE]` · `brief` (question, options, hidden truth, budget, autonomy) · `agent` · `remove` · `channel` |
| Wire | `link <agents> <channels> --mode rw\|r\|w\|off` · `wire <shape> [--reset]` |
| Recipes | `research "question" [--design panel\|adversarial\|delphi] [--seat NAME]` · `join <id> --as NAME [--backend human\|claude\|codex]` |
| Run | `step [--rounds N] [--rewire SHAPE] [--until-stable N] [--dry-run]` · `post` (inject a message) · `probe` (a private question no agent sees) · `note` |
| Observe | `round` (wiring, deliveries, answer moves, who read each post) · `answers` · `show` · `log [--full]` · `tail` |
| Compare | `fork [--round R]` · `replicate --n N` · `stats 'name.*'` · `export 'name.*'` (one CSV row per turn, for pandas or R) |
| Storage | `ls` · `lite status\|start\|stop` · `init <basin>` |

Every command has `--help`, and the reporting commands take `--json`.

**Topologies.** `all` · `isolated` · `complete` · `ring` · `star:HUB` · `edges:a>b,b<>c` · `random:K[:SEED]` · `match[:SEED]` (random pairs) · `disagree[:SEED]` (pairs agents whose current answers differ, never using the truth) · `teams:red=a,b/blue=c,d`. `step --rewire SHAPE` draws a fresh topology before every round. With `--autonomy true`, agents open, join and leave channels themselves.

**Agents.** Each agent has a role, private context, backend (`claude`, `codex`, `script:<command>`, or `join` for an open seat), model, effort and tools (`WebSearch`, `WebFetch`, `Read`, `Grep`, `Glob`, with `--cwd` pointing at a codebase). A turn returns posts, an answer, a confidence and private memory, validated against a JSON schema. Anything an agent was not allowed to do is dropped and recorded. Claude turns also record the exact model version and how many tool steps were taken, and a turn that had tools but used none is flagged.

**Specs.** A JSON file describes a whole design: question, options, truth, budget, agents (with `count` and per-copy `contexts`), channels, topology, opening posts and notes. See [examples/backup.json](examples/backup.json) and the [skill](skills/parallax/SKILL.md#spec).

## Patterns from the post

| Pattern | In Parallax | Example |
|---|---|---|
| Isolated cohorts | One channel per cohort. A record in `group-case` is invisible to readers of `group-counter`. | `research --design adversarial`, [examples/adversarial.json](examples/adversarial.json) |
| Moderator | An agent with read-only links into every cohort and a write-only `guidance` channel, or Claude steering between rounds. | same |
| Synthesis | `research` ends with a report event written from the whole log, citing positions. | same |
| Delphi | Panelists share no channel. After each round the median and range go to a read-only `feedback` channel. | `research --design delphi`, [examples/delphi.json](examples/delphi.json) |
| A person or remote agent joins | `parallax join <id> --as alice` takes an open seat; `post --as` just drops in a message. | |
| Audit how a conclusion formed | `log --full`, `round`, and S2 timestamps on every record | |
| Resume after a crash | Nothing to do: state is the log. Run the next `step`. | |

## Claude Code plugin

```text
/plugin install parallax --marketplace s2-streamstore/parallax
```

Then ask `/parallax <question>`. The [skill](skills/parallax/SKILL.md) gives Claude the research loop: frame a hypothesis, design, preview cost, run, steer between rounds, fork a control, replicate and report with run IDs. The plugin needs the `parallax` binary on `PATH`.

With Codex: `codex plugin marketplace add "$PWD"`, then `codex plugin add parallax@s2-streamstore`.

## Development

```sh
cargo test
cargo build && python3 tests/e2e.py   # private S2 Lite, scripted agents, no model calls
```

[MIT](LICENSE)
