//! The experiment journal. Every change to an experiment is one event in
//! `x/<id>/log`. State is never stored anywhere else: it is a fold over the
//! log, so any prefix of the log is a complete, replayable experiment and a
//! fork is just a copy of a prefix.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    store::{Record, Store},
};

pub fn log_stream(id: &str) -> String {
    format!("x/{id}/log")
}

pub fn channel_stream(id: &str, channel: &str) -> String {
    format!("x/{id}/ch/{channel}")
}

/// Names for experiments, agents and channels: short, stream-safe, unambiguous.
pub fn check_name(kind: &str, name: &str) -> Result<()> {
    let ok = !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphanumeric());
    if ok && name != "lab" {
        Ok(())
    } else {
        Err(Error::Invalid(format!(
            "{kind} name {name:?} must be 1-64 chars of letters, digits, '-', '_' or '.', start with a letter or digit, and not be 'lab'"
        )))
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Brief {
    /// What the agents are working on. Shown to every agent.
    #[serde(default)]
    pub question: String,
    /// If set, answers must be one of these.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    /// Known answer for scoring. Never shown to agents.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truth: Option<String>,
    /// Background shown to every agent.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub context: String,
    /// Maximum model calls (turns + probes) for the whole experiment.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget: Option<u32>,
    /// Agents may open, join and leave channels themselves.
    #[serde(default)]
    pub autonomy: bool,
}

/// Most recent undelivered messages shown per turn.
pub const INBOX: usize = 40;

#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct AgentDef {
    pub name: String,
    #[serde(default)]
    pub role: String,
    /// Private context: evidence only this agent has.
    #[serde(default)]
    pub context: String,
    /// claude, codex, or script:<shell command>
    #[serde(default = "default_backend")]
    pub backend: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort: Option<String>,
    /// Tools the agent may use during a turn (e.g. WebSearch, WebFetch, Read, Grep, Glob).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tools: Vec<String>,
    /// Working directory for file tools. Defaults to an empty temp dir.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
}

fn default_backend() -> String {
    "claude".into()
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct PostOut {
    pub to: String,
    pub text: String,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Op {
    /// open, join or leave
    pub op: String,
    pub channel: String,
    #[serde(default)]
    pub about: String,
}

/// What an agent decided in one turn.
#[derive(Serialize, Deserialize, Clone, Debug, Default, PartialEq)]
pub struct Out {
    #[serde(default)]
    pub posts: Vec<PostOut>,
    #[serde(default)]
    pub answer: String,
    #[serde(default)]
    pub confidence: f64,
    #[serde(default)]
    pub memory: String,
    #[serde(default)]
    pub ops: Vec<Op>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Turn {
    pub agent: String,
    pub round: u32,
    /// The agent saw the journal strictly before this sequence number.
    pub until: u64,
    /// Exact input the model received (the system prompt is derived from the agent).
    pub input: String,
    pub out: Out,
    /// Parts of the output that were not allowed (e.g. posts to unwritable channels).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rejected: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<u64>,
    /// Turns spent using tools before replying, when the backend reports it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_steps: Option<u32>,
    /// Exact model version(s) that served the turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    pub ms: u64,
    /// Posts delivered in this turn, as (journal seq, index within record).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivered: Option<Vec<(u64, usize)>>,
    /// Undelivered posts dropped because the inbox was full.
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub omitted: usize,
}

fn is_zero_usize(n: &usize) -> bool {
    *n == 0
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
#[serde(tag = "t", rename_all = "snake_case")]
pub enum Event {
    Brief(Brief),
    Agent(AgentDef),
    Remove {
        agent: String,
    },
    Channel {
        name: String,
        #[serde(default)]
        about: String,
        /// Joinable by agents when autonomy is on.
        #[serde(default)]
        open: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        by: Option<String>,
    },
    /// Set an agent's access to a channel. Both false removes access.
    Link {
        agent: String,
        channel: String,
        read: bool,
        write: bool,
        /// Skip the channel's history: only posts after this link are delivered.
        #[serde(default)]
        from_now: bool,
    },
    /// A message injected by the researcher (or anyone not an agent).
    Post {
        channel: String,
        from: String,
        text: String,
    },
    Turn(Turn),
    Fail {
        agent: String,
        round: u32,
        error: String,
    },
    /// A private question to an agent. Never visible to agents.
    Probe {
        agent: String,
        question: String,
        reply: String,
        #[serde(default)]
        confidence: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost_usd: Option<f64>,
    },
    /// Researcher's notebook: hypotheses, observations, conclusions.
    Note {
        text: String,
    },
    /// A seat with backend `join` is open for this round: whoever serves it
    /// with `parallax join` appends the matching turn.
    Ask {
        agent: String,
        round: u32,
        until: u64,
    },
    /// A synthesis of the run, written by a model that read the whole log.
    Report {
        by: String,
        text: String,
        #[serde(default)]
        answer: String,
        #[serde(default)]
        confidence: f64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cost_usd: Option<f64>,
    },
    /// This experiment copied events [0, at) from another.
    Fork {
        from: String,
        at: u64,
    },
}

impl Event {
    pub fn kind(&self) -> &'static str {
        match self {
            Event::Brief(_) => "brief",
            Event::Agent(_) => "agent",
            Event::Remove { .. } => "remove",
            Event::Channel { .. } => "channel",
            Event::Link { .. } => "link",
            Event::Post { .. } => "post",
            Event::Turn(_) => "turn",
            Event::Fail { .. } => "fail",
            Event::Probe { .. } => "probe",
            Event::Note { .. } => "note",
            Event::Ask { .. } => "ask",
            Event::Report { .. } => "report",
            Event::Fork { .. } => "fork",
        }
    }

    pub fn agent(&self) -> Option<&str> {
        match self {
            Event::Agent(a) => Some(&a.name),
            Event::Remove { agent }
            | Event::Link { agent, .. }
            | Event::Fail { agent, .. }
            | Event::Ask { agent, .. }
            | Event::Probe { agent, .. } => Some(agent),
            Event::Turn(t) => Some(&t.agent),
            Event::Post { from, .. } => Some(from),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub struct Access {
    pub read: bool,
    pub write: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct AgentState {
    pub def: AgentDef,
    pub access: BTreeMap<String, Access>,
    /// Per channel: posts with journal seq below this were already delivered.
    #[serde(skip)]
    pub cursor: BTreeMap<String, u64>,
    pub memory: String,
    pub answer: Option<Answer>,
    pub turns: u32,
    pub failures: u32,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct Answer {
    pub round: u32,
    pub text: String,
    pub confidence: f64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ChannelState {
    pub about: String,
    pub open: bool,
    pub by: Option<String>,
    pub posts: u32,
}

/// One delivered message, as an agent sees it.
#[derive(Clone, Debug, Serialize)]
pub struct Message {
    pub seq: u64,
    /// Index of the post within its journal record.
    pub i: usize,
    pub channel: String,
    pub from: String,
    pub text: String,
}

#[derive(Debug, Serialize)]
pub struct State {
    pub id: String,
    pub brief: Brief,
    pub agents: BTreeMap<String, AgentState>,
    pub channels: BTreeMap<String, ChannelState>,
    /// Next journal sequence number.
    pub tail: u64,
    pub round: u32,
    pub calls: u32,
    pub cost_usd: f64,
    pub fork: Option<(String, u64)>,
    #[serde(skip)]
    pub events: Vec<Record<Event>>,
}

impl State {
    pub fn new(id: &str) -> Self {
        Self {
            id: id.into(),
            brief: Brief::default(),
            agents: BTreeMap::new(),
            channels: BTreeMap::new(),
            tail: 0,
            round: 0,
            calls: 0,
            cost_usd: 0.0,
            fork: None,
            events: vec![],
        }
    }

    pub async fn load(store: &Store, id: &str) -> Result<Self> {
        check_name("experiment", id)?;
        let records = store.read_all::<Event>(&log_stream(id), 0).await?;
        if records.is_empty() {
            return Err(Error::Invalid(format!(
                "no experiment {id:?} in basin {} (create it with `parallax new {id}`)",
                store.label()
            )));
        }
        Ok(Self::fold(id, records))
    }

    /// State as it was just before journal sequence `until`.
    pub fn at(&self, until: u64) -> Self {
        let prefix = self
            .events
            .iter()
            .filter(|r| r.seq < until)
            .cloned()
            .collect();
        Self::fold(&self.id, prefix)
    }

    pub fn fold(id: &str, records: Vec<Record<Event>>) -> Self {
        let mut s = Self::new(id);
        for r in &records {
            s.apply(r.seq, &r.value);
            s.tail = r.seq + 1;
        }
        s.events = records;
        s
    }

    fn apply(&mut self, seq: u64, e: &Event) {
        match e {
            Event::Brief(b) => self.brief = b.clone(),
            Event::Agent(def) => {
                let entry = self.agents.entry(def.name.clone()).or_insert(AgentState {
                    def: def.clone(),
                    access: BTreeMap::new(),
                    cursor: BTreeMap::new(),
                    memory: String::new(),
                    answer: None,
                    turns: 0,
                    failures: 0,
                });
                entry.def = def.clone();
            }
            Event::Remove { agent } => {
                self.agents.remove(agent);
            }
            Event::Channel {
                name,
                about,
                open,
                by,
            } => {
                let c = self.channels.entry(name.clone()).or_default();
                c.about = about.clone();
                c.open = *open;
                c.by = by.clone();
            }
            Event::Link {
                agent,
                channel,
                read,
                write,
                from_now,
            } => {
                if let Some(a) = self.agents.get_mut(agent) {
                    if *read || *write {
                        a.access.insert(
                            channel.clone(),
                            Access {
                                read: *read,
                                write: *write,
                            },
                        );
                    } else {
                        a.access.remove(channel);
                    }
                    if *from_now {
                        a.cursor.insert(channel.clone(), seq);
                    }
                }
            }
            Event::Post { channel, .. } => {
                if let Some(c) = self.channels.get_mut(channel) {
                    c.posts += 1;
                }
            }
            Event::Turn(t) => {
                self.round = self.round.max(t.round);
                self.calls += 1;
                self.cost_usd += t.cost_usd.unwrap_or(0.0);
                let autonomy = self.brief.autonomy;
                // Channels opened in this turn.
                for op in &t.out.ops {
                    if op.op == "open" && autonomy && !self.channels.contains_key(&op.channel) {
                        self.channels.insert(
                            op.channel.clone(),
                            ChannelState {
                                about: op.about.clone(),
                                open: true,
                                by: Some(t.agent.clone()),
                                posts: 0,
                            },
                        );
                    }
                }
                let open: BTreeSet<String> = self
                    .channels
                    .iter()
                    .filter(|(_, c)| c.open)
                    .map(|(n, _)| n.clone())
                    .collect();
                if let Some(a) = self.agents.get_mut(&t.agent) {
                    // Everything readable before the turn was delivered.
                    for (ch, acc) in &a.access {
                        if acc.read {
                            a.cursor.insert(ch.clone(), t.until);
                        }
                    }
                    if autonomy {
                        for op in &t.out.ops {
                            match op.op.as_str() {
                                "open" | "join" if open.contains(&op.channel) => {
                                    a.access.insert(
                                        op.channel.clone(),
                                        Access {
                                            read: true,
                                            write: true,
                                        },
                                    );
                                }
                                "leave" => {
                                    a.access.remove(&op.channel);
                                }
                                _ => {}
                            }
                        }
                    }
                    a.memory = t.out.memory.clone();
                    a.answer = Some(Answer {
                        round: t.round,
                        text: t.out.answer.clone(),
                        confidence: t.out.confidence,
                    });
                    a.turns += 1;
                }
                for p in &t.out.posts {
                    if let Some(c) = self.channels.get_mut(&p.to) {
                        c.posts += 1;
                    }
                }
            }
            Event::Fail { agent, round, .. } => {
                self.round = self.round.max(*round);
                self.calls += 1;
                if let Some(a) = self.agents.get_mut(agent) {
                    a.failures += 1;
                }
            }
            Event::Probe { cost_usd, .. } => {
                self.calls += 1;
                self.cost_usd += cost_usd.unwrap_or(0.0);
            }
            Event::Note { .. } => {}
            Event::Ask { .. } => {}
            Event::Report { cost_usd, .. } => {
                self.calls += 1;
                self.cost_usd += cost_usd.unwrap_or(0.0);
            }
            Event::Fork { from, at } => self.fork = Some((from.clone(), *at)),
        }
    }

    /// Every post in the journal, in order: (seq, index within record, message).
    pub fn posts(&self) -> Vec<(u64, usize, Message)> {
        let mut out = vec![];
        for r in &self.events {
            match &r.value {
                Event::Post {
                    channel,
                    from,
                    text,
                } => out.push((
                    r.seq,
                    0,
                    Message {
                        seq: r.seq,
                        i: 0,
                        channel: channel.clone(),
                        from: from.clone(),
                        text: text.clone(),
                    },
                )),
                Event::Turn(t) => {
                    for (i, p) in t.out.posts.iter().enumerate() {
                        out.push((
                            r.seq,
                            i,
                            Message {
                                seq: r.seq,
                                i,
                                channel: p.to.clone(),
                                from: t.agent.clone(),
                                text: p.text.clone(),
                            },
                        ));
                    }
                }
                _ => {}
            }
        }
        out
    }

    /// Messages not yet delivered to `agent`, newest last. Returns (shown, omitted).
    pub fn inbox(&self, agent: &str) -> (Vec<Message>, usize) {
        let Some(a) = self.agents.get(agent) else {
            return (vec![], 0);
        };
        let mut all: Vec<Message> = self
            .posts()
            .into_iter()
            .map(|(_, _, m)| m)
            .filter(|m| {
                m.from != agent
                    && a.access.get(&m.channel).is_some_and(|x| x.read)
                    && m.seq >= a.cursor.get(&m.channel).copied().unwrap_or(0)
            })
            .collect();
        let keep = INBOX;
        let omitted = all.len().saturating_sub(keep);
        all.drain(..omitted);
        (all, omitted)
    }

    pub fn members(&self, channel: &str) -> Vec<String> {
        self.agents
            .iter()
            .filter(|(_, a)| a.access.contains_key(channel))
            .map(|(n, _)| n.clone())
            .collect()
    }

    pub fn is_correct(&self, answer: &str) -> Option<bool> {
        let truth = self.brief.truth.as_deref()?;
        Some(norm(answer) == norm(truth))
    }
}

fn norm(s: &str) -> String {
    s.trim().trim_end_matches('.').to_lowercase()
}

/// Append events to an experiment's journal at the expected tail, then
/// materialize any new posts into their channel streams.
pub async fn commit(store: &Store, state: &State, events: &[Event]) -> Result<u64> {
    if events.is_empty() {
        return Ok(state.tail);
    }
    let name = log_stream(&state.id);
    match store.append(&name, events, Some(state.tail)).await? {
        Ok(start) => {
            sync_channels(store, &state.id).await?;
            Ok(start)
        }
        Err(tail) => Err(Error::Conflict(format!(
            "experiment {} changed while this command ran (expected tail {}, found {tail}); rerun it",
            state.id, state.tail
        ))),
    }
}

/// Append one event wherever the tail is now (used for turns, which carry
/// their own causal snapshot in `until`).
pub async fn append(store: &Store, id: &str, event: &Event) -> Result<u64> {
    let seq = store
        .append(&log_stream(id), std::slice::from_ref(event), None)
        .await?
        .map_err(|t| Error::Conflict(format!("unexpected tail {t}")))?;
    Ok(seq)
}

#[derive(Serialize, Deserialize)]
pub struct ChannelRecord {
    /// Journal sequence number of the event that carried this post.
    pub j: u64,
    pub i: usize,
    pub from: String,
    pub text: String,
}

/// Make every channel stream contain exactly the posts in the journal.
/// Idempotent: each channel resumes after its last materialized (j, i).
pub async fn sync_channels(store: &Store, id: &str) -> Result<()> {
    let state = State::fold(id, store.read_all(&log_stream(id), 0).await?);
    let mut by_channel: BTreeMap<String, Vec<ChannelRecord>> = BTreeMap::new();
    for (j, i, m) in state.posts() {
        by_channel
            .entry(m.channel)
            .or_default()
            .push(ChannelRecord {
                j,
                i,
                from: m.from,
                text: m.text,
            });
    }
    for (channel, records) in by_channel {
        let name = channel_stream(id, &channel);
        let last = store
            .last::<ChannelRecord>(&name)
            .await?
            .map(|r| (r.value.j, r.value.i));
        let missing: Vec<_> = records
            .into_iter()
            .filter(|r| last.is_none_or(|l| (r.j, r.i) > l))
            .collect();
        for chunk in missing.chunks(500) {
            store.append(&name, chunk, None).await?.ok();
        }
    }
    Ok(())
}

/// Journal position that keeps everything up to and including round `r`
/// (and any interventions made after it, before round r+1 began).
pub fn round_cut(s: &State, r: u32) -> u64 {
    s.events
        .iter()
        .find(|e| match &e.value {
            Event::Turn(t) => t.round > r,
            Event::Fail { round, .. } | Event::Ask { round, .. } => *round > r,
            _ => false,
        })
        .map(|e| e.seq)
        .unwrap_or(s.tail)
}

/// Copy events [0, at) of `s` into a new experiment, then mark the fork.
/// Same sequence numbers, so every `until` and delivery reference stays valid.
pub async fn fork(store: &Store, s: &State, new: &str, at: u64) -> Result<()> {
    check_name("experiment", new)?;
    if store.tail(&log_stream(new)).await? > 0 {
        return Err(Error::Invalid(format!("experiment {new} already exists")));
    }
    let mut events: Vec<Event> = s
        .events
        .iter()
        .filter(|r| r.seq < at)
        .map(|r| r.value.clone())
        .collect();
    events.push(Event::Fork {
        from: s.id.clone(),
        at,
    });
    let name = log_stream(new);
    let mut next = 0u64;
    for chunk in events.chunks(200) {
        next = match store.append(&name, chunk, Some(next)).await? {
            Ok(start) => start + chunk.len() as u64,
            Err(t) => {
                return Err(Error::Conflict(format!(
                    "{new} changed during fork (tail {t})"
                )));
            }
        };
    }
    sync_channels(store, new).await
}
