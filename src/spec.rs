//! A whole experiment design in one JSON file, compiled to journal events.
//!
//! {
//!   "question": "...", "options": ["A","B"], "truth": "A", "context": "shared background",
//!   "budget": 60, "autonomy": false,
//!   "defaults": {"backend": "claude", "model": "...", "role": "...", "tools": []},
//!   "agents": [
//!     {"name": "ops", "role": "...", "context": "private evidence"},
//!     {"name": "skeptic", "count": 3, "contexts": ["clue 1", "clue 2", "clue 3"]}
//!   ],
//!   "channels": [{"name": "war-room", "about": "...", "members": ["ops"], "readers": [], "writers": [], "open": false}],
//!   "wire": ["teams:red=a,b/blue=c,d", "edges:a>c"],
//!   "posts": [{"channel": "war-room", "text": "...", "from": "lab"}],
//!   "notes": ["H1: ..."]
//! }
//!
//! Every field is optional.

use serde::Deserialize;

use crate::{
    error::{Error, Result},
    journal::{AgentDef, Brief, Event, State, check_name},
    model::validate_backend,
    topology,
};

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    question: Option<String>,
    options: Option<Vec<String>>,
    truth: Option<String>,
    context: Option<String>,
    budget: Option<u32>,
    autonomy: Option<bool>,
    #[serde(default)]
    defaults: Defaults,
    #[serde(default)]
    agents: Vec<AgentSpec>,
    #[serde(default)]
    channels: Vec<ChannelSpec>,
    #[serde(default)]
    wire: Wire,
    #[serde(default)]
    posts: Vec<PostSpec>,
    #[serde(default)]
    notes: Vec<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Defaults {
    backend: Option<String>,
    model: Option<String>,
    effort: Option<String>,
    role: Option<String>,
    tools: Option<Vec<String>>,
    cwd: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentSpec {
    name: String,
    role: Option<String>,
    #[serde(default)]
    context: String,
    /// One private context per copy when count > 1.
    #[serde(default)]
    contexts: Vec<String>,
    #[serde(default = "one")]
    count: usize,
    backend: Option<String>,
    model: Option<String>,
    effort: Option<String>,
    tools: Option<Vec<String>>,
    cwd: Option<String>,
}

fn one() -> usize {
    1
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ChannelSpec {
    name: String,
    #[serde(default)]
    about: String,
    #[serde(default)]
    open: bool,
    #[serde(default)]
    members: Vec<String>,
    #[serde(default)]
    readers: Vec<String>,
    #[serde(default)]
    writers: Vec<String>,
}

#[derive(Deserialize, Default)]
#[serde(untagged)]
enum Wire {
    #[default]
    None,
    One(String),
    Many(Vec<String>),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PostSpec {
    channel: String,
    text: String,
    #[serde(default = "lab")]
    from: String,
}

fn lab() -> String {
    "lab".into()
}

pub fn parse(text: &str) -> Result<Spec> {
    serde_json::from_str(text).map_err(|e| Error::Invalid(format!("spec: {e}")))
}

/// Compile a spec against the current state. Events are validated by folding
/// them onto a scratch copy as they are produced, so later sections can refer
/// to agents and channels created earlier in the same spec.
pub fn compile(base: &State, spec: Spec) -> Result<Vec<Event>> {
    let mut events = vec![];
    let mut all: Vec<Event> = base.events.iter().map(|r| r.value.clone()).collect();
    let mut scratch = refold(&base.id, &all);
    let push =
        |scratch: &mut State, all: &mut Vec<Event>, batch: Vec<Event>, events: &mut Vec<Event>| {
            all.extend(batch.iter().cloned());
            events.extend(batch);
            *scratch = refold(&scratch.id, all);
        };

    let touched_brief = spec.question.is_some()
        || spec.options.is_some()
        || spec.truth.is_some()
        || spec.context.is_some()
        || spec.budget.is_some()
        || spec.autonomy.is_some();
    if touched_brief {
        let mut b: Brief = base.brief.clone();
        if let Some(x) = spec.question {
            b.question = x;
        }
        if let Some(x) = spec.options {
            b.options = x;
        }
        if let Some(x) = spec.truth {
            b.truth = Some(x);
        }
        if let Some(x) = spec.context {
            b.context = x;
        }
        if let Some(x) = spec.budget {
            b.budget = Some(x);
        }
        if let Some(x) = spec.autonomy {
            b.autonomy = x;
        }
        check_brief(&b)?;
        push(&mut scratch, &mut all, vec![Event::Brief(b)], &mut events);
    }

    let d = spec.defaults;
    let mut agents = vec![];
    for a in spec.agents {
        if a.count == 0 || a.count > 256 {
            return Err(Error::Invalid(format!(
                "agent {}: count must be 1-256",
                a.name
            )));
        }
        if !a.contexts.is_empty() && a.contexts.len() != a.count {
            return Err(Error::Invalid(format!(
                "agent {}: {} contexts for count {}",
                a.name,
                a.contexts.len(),
                a.count
            )));
        }
        for i in 0..a.count {
            let name = if a.count == 1 {
                a.name.clone()
            } else {
                format!("{}-{}", a.name, i + 1)
            };
            let mut context = a.context.clone();
            if let Some(c) = a.contexts.get(i) {
                if !context.is_empty() {
                    context.push_str("\n\n");
                }
                context.push_str(c);
            }
            let def = AgentDef {
                name,
                role: a.role.clone().or(d.role.clone()).unwrap_or_default(),
                context,
                backend: a
                    .backend
                    .clone()
                    .or(d.backend.clone())
                    .unwrap_or_else(|| "claude".into()),
                model: a.model.clone().or(d.model.clone()),
                effort: a.effort.clone().or(d.effort.clone()),
                tools: a.tools.clone().or(d.tools.clone()).unwrap_or_default(),
                cwd: a.cwd.clone().or(d.cwd.clone()),
            };
            check_agent(&def)?;
            agents.push(Event::Agent(def));
        }
    }
    push(&mut scratch, &mut all, agents, &mut events);

    for c in spec.channels {
        check_name("channel", &c.name)?;
        let mut batch = vec![Event::Channel {
            name: c.name.clone(),
            about: c.about,
            open: c.open,
            by: None,
        }];
        let mut access: Vec<(&String, bool, bool)> = vec![];
        access.extend(c.members.iter().map(|m| (m, true, true)));
        access.extend(c.readers.iter().map(|m| (m, true, false)));
        access.extend(c.writers.iter().map(|m| (m, false, true)));
        for (m, read, write) in access {
            if !scratch.agents.contains_key(m) {
                return Err(Error::Invalid(format!(
                    "channel {}: no agent {m:?}",
                    c.name
                )));
            }
            batch.push(Event::Link {
                agent: m.clone(),
                channel: c.name.clone(),
                read,
                write,
                from_now: false,
            });
        }
        push(&mut scratch, &mut all, batch, &mut events);
    }

    let shapes = match spec.wire {
        Wire::None => vec![],
        Wire::One(s) => vec![s],
        Wire::Many(v) => v,
    };
    for shape in shapes {
        let names: Vec<String> = scratch.agents.keys().cloned().collect();
        let batch = topology::compile(&scratch, &shape, &names)?;
        push(&mut scratch, &mut all, batch, &mut events);
    }

    for p in spec.posts {
        if !scratch.channels.contains_key(&p.channel) {
            return Err(Error::Invalid(format!(
                "post to unknown channel {:?}",
                p.channel
            )));
        }
        push(
            &mut scratch,
            &mut all,
            vec![Event::Post {
                channel: p.channel,
                from: p.from,
                text: p.text,
            }],
            &mut events,
        );
    }
    for n in spec.notes {
        events.push(Event::Note { text: n });
    }
    Ok(events)
}

fn refold(id: &str, all: &[Event]) -> State {
    let recs = all
        .iter()
        .enumerate()
        .map(|(i, e)| crate::store::Record {
            seq: i as u64,
            timestamp: 0,
            value: e.clone(),
        })
        .collect();
    State::fold(id, recs)
}

pub fn check_brief(b: &Brief) -> Result<()> {
    if b.options.len() == 1 {
        return Err(Error::Invalid(
            "options needs at least two entries (or none)".into(),
        ));
    }
    if let Some(t) = &b.truth
        && !b.options.is_empty()
        && !b.options.contains(t)
    {
        return Err(Error::Invalid(format!(
            "truth {t:?} is not one of the options"
        )));
    }
    Ok(())
}

pub fn check_agent(a: &AgentDef) -> Result<()> {
    check_name("agent", &a.name)?;
    validate_backend(&a.backend)?;
    if let Some(dir) = &a.cwd
        && !std::path::Path::new(dir).is_dir()
    {
        return Err(Error::Invalid(format!(
            "agent {}: cwd {dir:?} is not a directory",
            a.name
        )));
    }
    Ok(())
}
