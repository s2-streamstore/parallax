//! Parallax: a lab for multi-agent experiments on durable S2 streams.

mod config;
mod error;
mod journal;
mod lite;
mod model;
mod report;
mod research;
mod spec;
mod store;
mod topology;
mod turn;

use std::{io::Read, time::Duration};

use clap::{Parser, Subcommand};
use futures::{StreamExt, future::join_all};
use miette::IntoDiagnostic;

use error::{Error, Result};
use journal::{AgentDef, Event, State, check_name, log_stream};
use store::Store;

#[derive(Parser)]
#[command(
    name = "parallax",
    version,
    about = "Multi-agent experiments on durable S2 streams",
    long_about = "Multi-agent experiments on durable S2 streams.\n\n\
Each experiment is one S2 stream (x/<id>/log) holding every event in order: the brief, \
agents, channels, links, posts, model turns with their exact inputs, probes and notes. \
Channels are materialized as their own streams (x/<id>/ch/<name>). State is a fold over the \
log, so any prefix is a complete experiment and a fork is a copy of a prefix.\n\n\
Without a configured basin, a disk-backed S2 Lite under ~/.parallax is started on demand."
)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
    /// S2 basin (cloud). Defaults to PARALLAX_BASIN or the config file; otherwise local S2 Lite.
    #[arg(long, global = true, env = "PARALLAX_BASIN")]
    basin: Option<String>,
    /// Use the local S2 Lite even if a cloud basin is configured.
    #[arg(long, global = true)]
    local: bool,
}

#[derive(clap::Args, Default)]
struct BriefArgs {
    /// The question every agent works on
    #[arg(long, short)]
    question: Option<String>,
    /// Constrain answers to these choices (comma separated)
    #[arg(long, value_delimiter = ',')]
    options: Option<Vec<String>>,
    /// Known answer for scoring; never shown to agents
    #[arg(long)]
    truth: Option<String>,
    /// Background shown to every agent (text, @file or -)
    #[arg(long)]
    context: Option<String>,
    /// Maximum model calls for the whole experiment
    #[arg(long)]
    budget: Option<u32>,
    /// Let agents open, join and leave channels
    #[arg(long)]
    autonomy: Option<bool>,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create an experiment
    New {
        id: String,
        #[command(flatten)]
        brief: BriefArgs,
        /// Build the whole design from a JSON spec (file or -)
        #[arg(long)]
        spec: Option<String>,
    },
    /// Change the brief: question, options, truth, budget, autonomy
    Brief {
        id: String,
        #[command(flatten)]
        brief: BriefArgs,
    },
    /// Add or redefine an agent
    Agent {
        id: String,
        name: String,
        /// Who the agent is and how it should behave (text, @file or -)
        #[arg(long)]
        role: Option<String>,
        /// Private information only this agent has (text, @file or -)
        #[arg(long)]
        context: Option<String>,
        /// claude, codex or script:<command>
        #[arg(long, default_value = "claude")]
        backend: String,
        #[arg(long)]
        model: Option<String>,
        /// Reasoning effort for claude (low, medium, high, xhigh, max)
        #[arg(long)]
        effort: Option<String>,
        /// Tools usable within a turn, e.g. WebSearch,WebFetch,Read,Grep,Glob
        #[arg(long, value_delimiter = ',')]
        tools: Vec<String>,
        /// Working directory for file tools
        #[arg(long)]
        cwd: Option<String>,
    },
    /// Remove an agent (its history stays in the log)
    Remove { id: String, agent: String },
    /// Create a channel
    Channel {
        id: String,
        name: String,
        #[arg(long, default_value = "")]
        about: String,
        /// Joinable by agents when autonomy is on
        #[arg(long)]
        open: bool,
        /// Agents given read+write access
        #[arg(long, value_delimiter = ',')]
        members: Vec<String>,
    },
    /// Set agents' access to channels: rw, r, w or off
    Link {
        id: String,
        /// Agents (comma separated, or *)
        agents: String,
        /// Channels (comma separated)
        channels: String,
        #[arg(long, default_value = "rw")]
        mode: String,
        /// Deliver only posts made after this link, not the channel's history
        #[arg(long)]
        from_now: bool,
    },
    /// Wire a topology: all, isolated, complete, ring, star:HUB, edges:a>b,..., random:K[:SEED], match[:SEED], teams:a,b/c,d
    Wire {
        id: String,
        shape: String,
        /// Limit to these agents (default all, in name order)
        #[arg(long, value_delimiter = ',')]
        agents: Option<Vec<String>>,
        /// Remove the agents' existing links first
        #[arg(long)]
        reset: bool,
    },
    /// Post a message into a channel as the researcher (or --as someone)
    Post {
        id: String,
        channel: String,
        /// Text, @file or -
        text: String,
        #[arg(long = "as", default_value = "lab")]
        from: String,
    },
    /// Run rounds: every selected agent takes one turn per round, concurrently
    Step {
        id: String,
        #[arg(long, short, default_value_t = 1)]
        rounds: u32,
        /// Only these agents (comma separated)
        #[arg(long, value_delimiter = ',')]
        agents: Option<Vec<String>>,
        /// Concurrent model calls
        #[arg(long, default_value_t = 8)]
        parallel: usize,
        /// Seconds before one call is abandoned
        #[arg(long, default_value_t = 600)]
        timeout: u64,
        /// Show the calls this would make
        #[arg(long)]
        dry_run: bool,
        /// Print only the answer summary
        #[arg(long)]
        quiet: bool,
        /// Re-draw this topology before every round, replacing all links (e.g. match:7 or random:2:7)
        #[arg(long)]
        rewire: Option<String>,
        /// Stop early once no answer has changed for N rounds in a row
        #[arg(long, value_name = "N")]
        until_stable: Option<u32>,
        /// Seconds a round waits for seats served by `parallax join`
        #[arg(long, default_value_t = 600)]
        join_timeout: u64,
    },
    /// Serve an open seat (an agent with backend `join`) as a person or a model, from any machine
    Join {
        id: String,
        /// The seat to take
        #[arg(long = "as")]
        name: String,
        /// human (answer at the terminal), claude, codex or script:<command>
        #[arg(long, default_value = "human")]
        backend: String,
        #[arg(long)]
        model: Option<String>,
        /// Leave after one turn
        #[arg(long)]
        once: bool,
        #[arg(long, default_value_t = 600)]
        timeout: u64,
    },
    /// From a question to a report: build a panel, adversarial or delphi run, run it and synthesize
    Research {
        question: String,
        /// Experiment ID (default: derived from the question)
        #[arg(long)]
        id: Option<String>,
        /// panel (independent, then cross-examination), adversarial (isolated cohorts and a moderator) or delphi
        #[arg(long, default_value = "panel")]
        design: String,
        /// Researchers, cohort members or panelists (the moderator is extra)
        #[arg(long, short = 'n', default_value_t = 3)]
        agents: usize,
        #[arg(long, short, default_value_t = 3)]
        rounds: u32,
        #[arg(long, default_value = "claude")]
        backend: String,
        #[arg(long)]
        model: Option<String>,
        /// Constrain answers to these choices (comma separated)
        #[arg(long, value_delimiter = ',')]
        options: Vec<String>,
        /// Do not give agents web search
        #[arg(long)]
        no_web: bool,
        /// Add an open seat for a person or remote agent to take with `parallax join` (repeatable)
        #[arg(long)]
        seat: Vec<String>,
        #[arg(long, default_value_t = 8)]
        parallel: usize,
        #[arg(long, default_value_t = 600)]
        timeout: u64,
        #[arg(long, default_value_t = 600)]
        join_timeout: u64,
        #[arg(long)]
        dry_run: bool,
    },
    /// Ask agents a private question (agent name or *); recorded, never shown to agents
    Probe {
        id: String,
        agent: String,
        question: String,
        #[arg(long, default_value_t = 600)]
        timeout: u64,
    },
    /// Write to the lab notebook
    Note { id: String, text: String },
    /// Copy an experiment's log up to a point into a new experiment
    Fork {
        id: String,
        new: String,
        /// Keep events before this journal sequence number
        #[arg(long, conflicts_with = "round")]
        at: Option<u64>,
        /// Keep everything up to and including this round
        #[arg(long)]
        round: Option<u32>,
    },
    /// Re-run the same experiment N times from the same point (forks named <id>.1, <id>.2, …)
    Replicate {
        id: String,
        /// Number of replicates to add
        #[arg(long, short, default_value_t = 5)]
        n: usize,
        /// Rounds to run in each replicate
        #[arg(long, short, default_value_t = 1)]
        rounds: u32,
        /// Start from after this round (default: the end of the log)
        #[arg(long, conflicts_with = "at")]
        round: Option<u32>,
        /// Start from this journal sequence number
        #[arg(long)]
        at: Option<u64>,
        /// Re-draw this topology before every round in every replicate
        #[arg(long)]
        rewire: Option<String>,
        /// Replicates run at once
        #[arg(long, default_value_t = 2)]
        jobs: usize,
        #[arg(long, default_value_t = 8)]
        parallel: usize,
        #[arg(long, default_value_t = 600)]
        timeout: u64,
        #[arg(long)]
        dry_run: bool,
    },
    /// Pool experiments by round: accuracy, all-correct rate, confidence (mean ± 95% CI). `name.*` selects replicates
    Stats {
        ids: Vec<String>,
        #[arg(long)]
        json: bool,
    },
    /// Tidy data, one row per turn, as CSV (or JSON lines) for pandas or R. `name.*` selects replicates
    Export {
        ids: Vec<String>,
        #[arg(long)]
        json: bool,
    },
    /// Summary: brief, agents, channels, answers, cost
    Show {
        id: String,
        #[arg(long)]
        json: bool,
    },
    /// Read the journal
    Log {
        id: String,
        #[arg(long, default_value_t = 0)]
        from: u64,
        #[arg(long)]
        to: Option<u64>,
        /// Only events involving this agent
        #[arg(long)]
        agent: Option<String>,
        /// Only these kinds: brief, agent, channel, link, post, turn, fail, probe, note, fork
        #[arg(long, value_delimiter = ',')]
        kind: Option<Vec<String>>,
        /// Include full inputs, contexts and replies
        #[arg(long)]
        full: bool,
        #[arg(long)]
        json: bool,
    },
    /// One round in detail: wiring, what each agent received, answer moves, who read its posts
    Round {
        id: String,
        /// Round number (default: latest)
        round: Option<u32>,
        #[arg(long)]
        json: bool,
    },
    /// Answers by round, with tallies and accuracy; several experiments side by side
    Answers {
        ids: Vec<String>,
        #[arg(long)]
        json: bool,
    },
    /// Follow an experiment (or one channel stream) live
    Tail {
        id: String,
        #[arg(long)]
        channel: Option<String>,
        /// Start from this sequence number (default: the current tail)
        #[arg(long)]
        from: Option<u64>,
    },
    /// List experiments
    Ls,
    /// Local S2 Lite: status, start or stop
    Lite {
        #[arg(default_value = "status")]
        action: String,
        /// Port for `serve` (internal)
        #[arg(long, hide = true)]
        port: Option<u16>,
        /// Data directory for `serve` (internal)
        #[arg(long, hide = true)]
        root: Option<std::path::PathBuf>,
    },
    /// Create or configure a cloud S2 basin for experiments
    Init { basin: String },
}

fn text(arg: &str) -> Result<String> {
    if arg == "-" {
        let mut s = String::new();
        std::io::stdin().read_to_string(&mut s)?;
        Ok(s)
    } else if let Some(path) = arg.strip_prefix('@') {
        Ok(std::fs::read_to_string(path).map_err(|e| Error::Invalid(format!("{path}: {e}")))?)
    } else {
        Ok(arg.to_owned())
    }
}

/// A spec argument is a path, @path, or - for stdin.
fn spec_text(arg: &str) -> Result<String> {
    if arg == "-" || arg.starts_with('@') {
        return text(arg);
    }
    std::fs::read_to_string(arg).map_err(|e| Error::Invalid(format!("{arg}: {e}")))
}

fn brief_from(base: &journal::Brief, a: BriefArgs) -> Result<journal::Brief> {
    let mut b = base.clone();
    if let Some(x) = a.question {
        b.question = text(&x)?;
    }
    if let Some(x) = a.options {
        b.options = x.into_iter().map(|o| o.trim().to_owned()).collect();
    }
    if let Some(x) = a.truth {
        b.truth = if x.is_empty() { None } else { Some(x) };
    }
    if let Some(x) = a.context {
        b.context = text(&x)?;
    }
    if let Some(x) = a.budget {
        b.budget = Some(x);
    }
    if let Some(x) = a.autonomy {
        b.autonomy = x;
    }
    spec::check_brief(&b)?;
    Ok(b)
}

/// Experiment IDs, expanding a trailing `*` to every experiment with that prefix.
async fn expand(store: &Store, ids: &[String]) -> Result<Vec<String>> {
    let mut names = vec![];
    for id in ids {
        match id.strip_suffix('*') {
            Some(prefix) => {
                for n in store.list(&format!("x/{prefix}")).await? {
                    if let Some(x) = n.strip_prefix("x/").and_then(|n| n.strip_suffix("/log"))
                        && store.tail(&n).await? > 0
                    {
                        names.push(x.to_owned());
                    }
                }
            }
            None => names.push(id.clone()),
        }
    }
    if names.is_empty() {
        return Err(Error::Invalid("no experiments matched".into()));
    }
    Ok(names)
}

fn split(list: &str) -> Vec<String> {
    list.split(',')
        .map(|x| x.trim().to_owned())
        .filter(|x| !x.is_empty())
        .collect()
}

fn expand_agents(s: &State, list: &str) -> Result<Vec<String>> {
    let mut out = vec![];
    for a in split(list) {
        if a == "*" {
            out.extend(s.agents.keys().cloned());
        } else if s.agents.contains_key(&a) {
            out.push(a);
        } else {
            return Err(Error::Invalid(format!("no agent {a:?} in {}", s.id)));
        }
    }
    Ok(out)
}

#[tokio::main]
async fn main() -> miette::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();
    run(Cli::parse()).await.into_diagnostic()
}

async fn run(cli: Cli) -> Result<()> {
    let config = config::Config::load()?;
    // Commands that do not need a store.
    match &cli.command {
        Cmd::Lite { action, port, root } => {
            match action.as_str() {
                "serve" => {
                    let (Some(port), Some(root)) = (port, root.clone()) else {
                        return Err(Error::Invalid("lite serve needs --port and --root".into()));
                    };
                    lite::serve(*port, root).await?;
                }
                "status" => match lite::read_state() {
                    Some(s) => println!(
                        "local S2 Lite: pid {} port {} data {}",
                        s.pid,
                        s.port,
                        s.root.display()
                    ),
                    None => println!(
                        "local S2 Lite is not running (data in {})",
                        lite::root().display()
                    ),
                },
                "start" => println!("local S2 Lite on port {}", lite::ensure().await?),
                "stop" => println!(
                    "{}",
                    if lite::stop()? {
                        "stopped"
                    } else {
                        "was not running"
                    }
                ),
                other => {
                    return Err(Error::Invalid(format!(
                        "lite {other}: use status, start or stop"
                    )));
                }
            }
            return Ok(());
        }
        Cmd::Init { basin } => {
            let s2 = store::client(&config)?;
            store::ensure_basin(&s2, basin).await?;
            println!("basin {basin} is ready; set PARALLAX_BASIN={basin}");
            return Ok(());
        }
        _ => {}
    }
    let store = Store::open(&config, cli.basin.as_deref(), cli.local).await?;
    match cli.command {
        Cmd::New { id, brief, spec } => {
            check_name("experiment", &id)?;
            if store.tail(&log_stream(&id)).await? > 0 {
                return Err(Error::Invalid(format!(
                    "experiment {id} already exists in {}",
                    store.label()
                )));
            }
            let empty = State::new(&id);
            let mut events = vec![Event::Brief(brief_from(&journal::Brief::default(), brief)?)];
            if let Some(path) = spec {
                let mut s = State::new(&id);
                s.events = vec![store::Record {
                    seq: 0,
                    timestamp: 0,
                    value: events[0].clone(),
                }];
                let s = State::fold(&id, s.events);
                events.extend(spec::compile(&s, spec::parse(&spec_text(&path)?)?)?);
            }
            journal::commit(&store, &empty, &events).await?;
            let s = State::load(&store, &id).await?;
            print!("{}", report::show(&s, &store.label()));
        }
        Cmd::Brief { id, brief } => {
            let s = State::load(&store, &id).await?;
            let b = brief_from(&s.brief, brief)?;
            journal::commit(&store, &s, &[Event::Brief(b)]).await?;
            println!("brief updated");
        }
        Cmd::Agent {
            id,
            name,
            role,
            context,
            backend,
            model,
            effort,
            tools,
            cwd,
        } => {
            let s = State::load(&store, &id).await?;
            let prev = s.agents.get(&name).map(|a| a.def.clone());
            let def = AgentDef {
                name: name.clone(),
                role: match role {
                    Some(r) => text(&r)?,
                    None => prev.as_ref().map(|p| p.role.clone()).unwrap_or_default(),
                },
                context: match context {
                    Some(c) => text(&c)?,
                    None => prev.as_ref().map(|p| p.context.clone()).unwrap_or_default(),
                },
                backend,
                model,
                effort,
                tools,
                cwd: cwd.map(|c| {
                    std::fs::canonicalize(&c)
                        .map(|p| p.display().to_string())
                        .unwrap_or(c)
                }),
            };
            spec::check_agent(&def)?;
            journal::commit(&store, &s, &[Event::Agent(def)]).await?;
            println!(
                "{} agent {name}",
                if prev.is_some() { "updated" } else { "added" }
            );
        }
        Cmd::Remove { id, agent } => {
            let s = State::load(&store, &id).await?;
            expand_agents(&s, &agent)?;
            journal::commit(
                &store,
                &s,
                &[Event::Remove {
                    agent: agent.clone(),
                }],
            )
            .await?;
            println!("removed {agent}");
        }
        Cmd::Channel {
            id,
            name,
            about,
            open,
            members,
        } => {
            check_name("channel", &name)?;
            let s = State::load(&store, &id).await?;
            let mut events = vec![Event::Channel {
                name: name.clone(),
                about,
                open,
                by: None,
            }];
            for m in expand_agents(&s, &members.join(","))? {
                events.push(Event::Link {
                    agent: m,
                    channel: name.clone(),
                    read: true,
                    write: true,
                    from_now: false,
                });
            }
            journal::commit(&store, &s, &events).await?;
            println!("channel {name} ({} members)", events.len() - 1);
        }
        Cmd::Link {
            id,
            agents,
            channels,
            mode,
            from_now,
        } => {
            let s = State::load(&store, &id).await?;
            let (read, write) = match mode.as_str() {
                "rw" => (true, true),
                "r" => (true, false),
                "w" => (false, true),
                "off" => (false, false),
                m => return Err(Error::Invalid(format!("mode {m:?}: use rw, r, w or off"))),
            };
            let mut events = vec![];
            for ch in split(&channels) {
                if !s.channels.contains_key(&ch) {
                    return Err(Error::Invalid(format!(
                        "no channel {ch:?}; create it with `parallax channel`"
                    )));
                }
                for a in expand_agents(&s, &agents)? {
                    events.push(Event::Link {
                        agent: a,
                        channel: ch.clone(),
                        read,
                        write,
                        from_now,
                    });
                }
            }
            journal::commit(&store, &s, &events).await?;
            println!("{} links set", events.len());
        }
        Cmd::Wire {
            id,
            shape,
            agents,
            reset,
        } => {
            let s = State::load(&store, &id).await?;
            let names = match agents {
                Some(list) => expand_agents(&s, &list.join(","))?,
                None => s.agents.keys().cloned().collect(),
            };
            let mut events = if reset {
                topology::compile(&s, "isolated", &names)?
            } else {
                vec![]
            };
            events.extend(topology::compile(&s, &shape, &names)?);
            journal::commit(&store, &s, &events).await?;
            print!(
                "{}",
                report::show(&State::load(&store, &id).await?, &store.label())
            );
        }
        Cmd::Post {
            id,
            channel,
            text: body,
            from,
        } => {
            let s = State::load(&store, &id).await?;
            if !s.channels.contains_key(&channel) {
                return Err(Error::Invalid(format!("no channel {channel:?}")));
            }
            let seq = journal::commit(
                &store,
                &s,
                &[Event::Post {
                    channel: channel.clone(),
                    from,
                    text: text(&body)?,
                }],
            )
            .await?;
            println!(
                "#{seq} posted to {channel} ({} readers)",
                s.members(&channel).len()
            );
        }
        Cmd::Step {
            id,
            rounds,
            agents,
            parallel,
            timeout,
            dry_run,
            quiet,
            rewire,
            until_stable,
            join_timeout,
        } => {
            let opts = turn::StepOpts {
                rounds,
                agents,
                parallel,
                timeout: Duration::from_secs(timeout),
                dry_run,
                quiet,
                rewire,
                stable: until_stable,
                join_wait: Duration::from_secs(join_timeout),
            };
            let results = turn::step(&store, &id, &opts).await?;
            if !dry_run {
                let s = State::load(&store, &id).await?;
                let failed: usize = results.iter().map(|r| r.failures.len()).sum();
                print!("{}", report::answers_text(&s));
                println!(
                    "calls {}{} · ${:.4}{}",
                    s.calls,
                    s.brief.budget.map(|b| format!("/{b}")).unwrap_or_default(),
                    s.cost_usd,
                    if failed > 0 {
                        format!(
                            " · {failed} failed turns (see `parallax log {id} --kind fail --full`)"
                        )
                    } else {
                        String::new()
                    }
                );
            }
        }
        Cmd::Join {
            id,
            name,
            backend,
            model,
            once,
            timeout,
        } => {
            let opts = turn::JoinOpts {
                name,
                backend,
                model,
                once,
                timeout: Duration::from_secs(timeout),
            };
            turn::join(&store, &id, &opts).await?;
        }
        Cmd::Research {
            question,
            id,
            design,
            agents,
            rounds,
            backend,
            model,
            options,
            no_web,
            seat,
            parallel,
            timeout,
            join_timeout,
            dry_run,
        } => {
            let question = text(&question)?;
            let id = id.unwrap_or_else(|| {
                let slug: String = question
                    .to_lowercase()
                    .split(|c: char| !c.is_ascii_alphanumeric())
                    .filter(|w| w.len() > 3)
                    .take(3)
                    .collect::<Vec<_>>()
                    .join("-");
                let stamp = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_secs() % 46656)
                    .unwrap_or(0);
                format!(
                    "r-{}-{stamp}",
                    if slug.is_empty() { "q".into() } else { slug }
                )
            });
            let web = backend == "claude" && !no_web;
            let opts = research::Opts {
                question,
                id,
                design,
                agents,
                rounds,
                backend,
                model,
                tools: if web {
                    vec!["WebSearch".into(), "WebFetch".into()]
                } else {
                    vec![]
                },
                options: options.into_iter().map(|o| o.trim().to_owned()).collect(),
                seats: seat,
                parallel,
                timeout: Duration::from_secs(timeout),
                join_wait: Duration::from_secs(join_timeout),
                dry_run,
            };
            research::run(&store, &opts).await?;
        }
        Cmd::Probe {
            id,
            agent,
            question,
            timeout,
        } => {
            let s = State::load(&store, &id).await?;
            let targets = expand_agents(&s, &agent)?;
            let q = text(&question)?;
            let results = join_all(
                targets
                    .iter()
                    .map(|a| turn::probe(&store, &id, a, &q, Duration::from_secs(timeout))),
            )
            .await;
            for (a, r) in targets.iter().zip(results) {
                match r {
                    Ok((seq, reply, conf)) => println!("#{seq} {a} ({conf:.2}): {reply}"),
                    Err(e) => println!("{a} FAILED: {e}"),
                }
            }
        }
        Cmd::Note { id, text: body } => {
            let s = State::load(&store, &id).await?;
            let seq = journal::commit(&store, &s, &[Event::Note { text: text(&body)? }]).await?;
            println!("#{seq} noted");
        }
        Cmd::Fork { id, new, at, round } => {
            let s = State::load(&store, &id).await?;
            let at = match (at, round) {
                (Some(a), _) => a.min(s.tail),
                (None, Some(r)) => journal::round_cut(&s, r),
                (None, None) => s.tail,
            };
            journal::fork(&store, &s, &new, at).await?;
            let f = State::load(&store, &new).await?;
            println!(
                "forked {id} at #{at} → {new} (round {}, {} events copied, no model calls)",
                f.round, at
            );
        }
        Cmd::Replicate {
            id,
            n,
            rounds,
            round,
            at,
            rewire,
            jobs,
            parallel,
            timeout,
            dry_run,
        } => {
            let s = State::load(&store, &id).await?;
            let cut = match (at, round) {
                (Some(a), _) => a.min(s.tail),
                (None, Some(r)) => journal::round_cut(&s, r),
                (None, None) => s.tail,
            };
            let base = s.at(cut);
            let calls = n * rounds as usize * base.agents.len();
            if dry_run {
                println!(
                    "would fork {id} at #{cut} (after round {}) {n} times and run {rounds} round(s) × {} agents each = {calls} model calls{}",
                    base.round,
                    base.agents.len(),
                    rewire
                        .as_deref()
                        .map(|r| format!(", rewiring {r} each round"))
                        .unwrap_or_default()
                );
                return Ok(());
            }
            let existing = store.list(&format!("x/{id}.")).await?;
            let mut k = 1;
            let mut names = vec![];
            while names.len() < n {
                let name = format!("{id}.{k}");
                if !existing.contains(&log_stream(&name))
                    || store.tail(&log_stream(&name)).await? == 0
                {
                    names.push(name);
                }
                k += 1;
            }
            for name in &names {
                journal::fork(&store, &s, name, cut).await?;
                // Each replicate may spend exactly its share.
                let f = State::load(&store, name).await?;
                let mut b = f.brief.clone();
                b.budget = Some(f.calls + rounds * f.agents.len() as u32);
                journal::commit(&store, &f, &[Event::Brief(b)]).await?;
            }
            println!(
                "forked {id} at #{cut} → {} ; running {calls} model calls",
                names.join(", ")
            );
            let opts = turn::StepOpts {
                rounds,
                agents: None,
                parallel,
                timeout: Duration::from_secs(timeout),
                dry_run: false,
                quiet: true,
                rewire,
                stable: None,
                join_wait: Duration::from_secs(timeout),
            };
            let runs = futures::stream::iter(names.iter().map(|name| {
                let (store, opts) = (&store, &opts);
                async move { (name, turn::step(store, name, opts).await) }
            }))
            .buffer_unordered(jobs.max(1));
            futures::pin_mut!(runs);
            let mut failed = 0;
            while let Some((name, r)) = runs.next().await {
                match r {
                    Ok(results) => {
                        let f: usize = results.iter().map(|x| x.failures.len()).sum();
                        failed += f;
                        let st = State::load(&store, name).await?;
                        let v = report::answers(&st);
                        let last = v["rounds"]
                            .as_array()
                            .and_then(|r| r.last().cloned())
                            .unwrap_or_default();
                        println!(
                            "  {name}: {}/{} correct · ${:.4}{}",
                            last["correct"],
                            last["of"],
                            st.cost_usd,
                            if f > 0 {
                                format!(" · {f} failed turns")
                            } else {
                                String::new()
                            }
                        );
                    }
                    Err(e) => println!("  {name} FAILED: {e}"),
                }
            }
            let states =
                futures::future::try_join_all(names.iter().map(|n| State::load(&store, n))).await?;
            print!(
                "{}",
                report::stats_text(&format!("{id} replicates"), &report::stats(&states))
            );
            if failed > 0 {
                println!(
                    "{failed} failed turns: see `parallax log <replicate> --kind fail --full`"
                );
            }
        }
        Cmd::Stats { ids, json } => {
            let names = expand(&store, &ids).await?;
            let states =
                futures::future::try_join_all(names.iter().map(|n| State::load(&store, n))).await?;
            let v = report::stats(&states);
            if json {
                println!("{v}");
            } else {
                print!("{}", report::stats_text(&ids.join(" "), &v));
            }
        }
        Cmd::Export { ids, json } => {
            let names = expand(&store, &ids).await?;
            let states =
                futures::future::try_join_all(names.iter().map(|n| State::load(&store, n))).await?;
            print!("{}", report::export(&states, json));
        }
        Cmd::Show { id, json } => {
            let s = State::load(&store, &id).await?;
            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(
                        &serde_json::json!({"state": s, "answers": report::answers(&s)})
                    )?
                );
            } else {
                print!("{}", report::show(&s, &store.label()));
            }
        }
        Cmd::Log {
            id,
            from,
            to,
            agent,
            kind,
            full,
            json,
        } => {
            let s = State::load(&store, &id).await?;
            for r in s.events.iter().filter(|r| {
                r.seq >= from
                    && to.is_none_or(|t| r.seq <= t)
                    && agent
                        .as_ref()
                        .is_none_or(|a| r.value.agent() == Some(a.as_str()))
                    && kind
                        .as_ref()
                        .is_none_or(|k| k.iter().any(|k| k == r.value.kind()))
            }) {
                if json {
                    println!(
                        "{}",
                        serde_json::json!({"seq": r.seq, "timestamp": r.timestamp, "event": r.value})
                    );
                } else {
                    println!("{}", report::event_line(r, &s, full));
                }
            }
        }
        Cmd::Round { id, round, json } => {
            let s = State::load(&store, &id).await?;
            let v = report::round(&s, round).ok_or_else(|| {
                Error::Invalid(format!(
                    "{id} has no turns in round {}",
                    round.unwrap_or(s.round)
                ))
            })?;
            if json {
                println!("{v}");
            } else {
                print!("{}", report::round_text(&v));
            }
        }
        Cmd::Answers { ids, json } => {
            if ids.is_empty() {
                return Err(Error::Invalid("give at least one experiment".into()));
            }
            for id in ids {
                let s = State::load(&store, &id).await?;
                if json {
                    println!("{}", report::answers(&s));
                } else {
                    print!("{}", report::answers_text(&s));
                }
            }
        }
        Cmd::Tail { id, channel, from } => {
            let s = State::load(&store, &id).await?;
            match channel {
                Some(ch) => {
                    let name = journal::channel_stream(&id, &ch);
                    let start = match from {
                        Some(f) => f,
                        None => store.tail(&name).await?,
                    };
                    eprintln!(
                        "following s2://{}/{name} from {start} (Ctrl-C to stop)",
                        store.basin_name
                    );
                    store
                        .follow::<journal::ChannelRecord>(&name, start, |r| {
                            println!(
                                "{ch} #{} (log #{}) {}: {}",
                                r.seq, r.value.j, r.value.from, r.value.text
                            );
                            Ok(())
                        })
                        .await?;
                }
                None => {
                    let start = from.unwrap_or(s.tail);
                    eprintln!(
                        "following s2://{}/{} from {start} (Ctrl-C to stop)",
                        store.basin_name,
                        log_stream(&id)
                    );
                    store
                        .follow::<Event>(&log_stream(&id), start, |r| {
                            println!("{}", report::event_line(&r, &s, false));
                            Ok(())
                        })
                        .await?;
                }
            }
        }
        Cmd::Ls => {
            let names = store.list("x/").await?;
            let ids: Vec<&str> = names
                .iter()
                .filter_map(|n| n.strip_prefix("x/")?.strip_suffix("/log"))
                .collect();
            if ids.is_empty() {
                println!("no experiments in {}", store.label());
            }
            for id in ids {
                // Reads create streams on demand, so a rejected `new` can leave an empty log.
                if store.tail(&log_stream(id)).await? == 0 {
                    continue;
                }
                let s = State::load(&store, id).await?;
                println!(
                    "{id} · r{} · {} agents · {} calls · ${:.4}{} · {}",
                    s.round,
                    s.agents.len(),
                    s.calls,
                    s.cost_usd,
                    s.fork
                        .as_ref()
                        .map(|(f, a)| format!(" · fork of {f}@{a}"))
                        .unwrap_or_default(),
                    model::clip(&s.brief.question, 70)
                );
            }
        }
        Cmd::Lite { .. } | Cmd::Init { .. } => unreachable!(),
    }
    Ok(())
}
