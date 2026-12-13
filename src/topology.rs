//! Topology shapes compiled into Channel and Link events.
//!
//! Directed graphs use one outbox channel per agent, `from-<agent>`, written
//! only by its owner; an edge a>b means b reads `from-a`. Group shapes use
//! shared read+write channels.
//!
//!   all                  one shared channel `all`
//!   isolated             remove every link of the selected agents
//!   complete             everyone reads everyone's outbox
//!   ring                 a>b>c>…>a
//!   star:HUB             HUB reads everyone, everyone reads HUB
//!   edges:a>b,b>c,c<>d   explicit directed edges (<> for both ways)
//!   random:K[:SEED]      each agent reads K random others
//!   match[:SEED]         random disjoint pairs that hear each other (odd one out hears nobody)
//!   disagree[:SEED]      pairs that hear each other, matching agents whose current answers
//!                        differ (most confident with most confident); the rest are matched
//!                        at random. Uses answers and confidence only, never the truth.
//!   teams:a,b/c,d        shared channels team-1, team-2 (or teams:red=a,b/blue=c,d)

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    error::{Error, Result},
    journal::{Event, State, check_name},
};

/// Small deterministic PRNG so shapes are reproducible from their seed.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize % n.max(1)
    }
}

/// The shape to use for one round of a rewiring run: seeded shapes get
/// SEED + round so every round draws a fresh, reproducible topology.
pub fn for_round(shape: &str, round: u32) -> String {
    let (kind, arg) = shape.split_once(':').unwrap_or((shape, ""));
    match kind {
        "random" => {
            let mut parts = arg.splitn(2, ':');
            let k = parts.next().unwrap_or("");
            let seed: u64 = parts.next().and_then(|x| x.parse().ok()).unwrap_or(1);
            format!("random:{k}:{}", seed + round as u64)
        }
        "match" | "disagree" => {
            format!("{kind}:{}", arg.parse::<u64>().unwrap_or(1) + round as u64)
        }
        _ => shape.to_owned(),
    }
}

pub fn outbox(agent: &str) -> String {
    format!("from-{agent}")
}

fn link(agent: &str, channel: &str, read: bool, write: bool) -> Event {
    Event::Link {
        agent: agent.into(),
        channel: channel.into(),
        read,
        write,
        from_now: false,
    }
}

fn channel(name: &str, about: String) -> Event {
    Event::Channel {
        name: name.into(),
        about,
        open: false,
        by: None,
    }
}

pub fn compile(s: &State, shape: &str, agents: &[String]) -> Result<Vec<Event>> {
    let (kind, arg) = shape.split_once(':').unwrap_or((shape, ""));
    let mut ev = vec![];
    let mut edges: BTreeSet<(String, String)> = BTreeSet::new();
    let n = agents.len();
    match kind {
        "all" => {
            if !s.channels.contains_key("all") {
                ev.push(channel("all", "everyone".into()));
            }
            for a in agents {
                ev.push(link(a, "all", true, true));
            }
            return Ok(ev);
        }
        "isolated" => {
            for a in agents {
                for ch in s.agents[a].access.keys() {
                    ev.push(link(a, ch, false, false));
                }
            }
            return Ok(ev);
        }
        "complete" => {
            for a in agents {
                for b in agents {
                    if a != b {
                        edges.insert((a.clone(), b.clone()));
                    }
                }
            }
        }
        "ring" => {
            for i in 0..n {
                let (a, b) = (&agents[i], &agents[(i + 1) % n]);
                if a != b {
                    edges.insert((a.clone(), b.clone()));
                }
            }
        }
        "star" => {
            let hub = arg.to_owned();
            if !s.agents.contains_key(&hub) {
                return Err(Error::Invalid(format!("star hub {hub:?} is not an agent")));
            }
            for a in agents.iter().filter(|a| **a != hub) {
                edges.insert((a.clone(), hub.clone()));
                edges.insert((hub.clone(), a.clone()));
            }
        }
        "edges" => {
            for e in arg.split(',').filter(|e| !e.trim().is_empty()) {
                let e = e.trim();
                let (a, b, both) = if let Some((a, b)) = e.split_once("<>") {
                    (a, b, true)
                } else if let Some((a, b)) = e.split_once('>') {
                    (a, b, false)
                } else if let Some((b, a)) = e.split_once('<') {
                    (a, b, false)
                } else {
                    return Err(Error::Invalid(format!(
                        "edge {e:?} must look like a>b, a<b or a<>b"
                    )));
                };
                for x in [a, b] {
                    if !s.agents.contains_key(x) {
                        return Err(Error::Invalid(format!("edge {e:?}: no agent {x:?}")));
                    }
                }
                edges.insert((a.into(), b.into()));
                if both {
                    edges.insert((b.into(), a.into()));
                }
            }
        }
        "random" => {
            let mut parts = arg.split(':');
            let k: usize = parts
                .next()
                .and_then(|x| x.parse().ok())
                .ok_or_else(|| Error::Invalid("random:K needs a number K".into()))?;
            let mut rng = Rng(parts.next().and_then(|x| x.parse().ok()).unwrap_or(1));
            for b in agents {
                let mut others: Vec<&String> = agents.iter().filter(|a| *a != b).collect();
                for _ in 0..k.min(others.len()) {
                    let a = others.remove(rng.below(others.len()));
                    edges.insert((a.clone(), b.clone()));
                }
            }
        }
        "match" => {
            let mut rng = Rng(arg.parse().unwrap_or(1));
            let mut order: Vec<&String> = agents.iter().collect();
            for i in (1..order.len()).rev() {
                order.swap(i, rng.below(i + 1));
            }
            for pair in order.chunks(2) {
                if let [a, b] = pair {
                    edges.insert(((*a).clone(), (*b).clone()));
                    edges.insert(((*b).clone(), (*a).clone()));
                }
            }
        }
        "disagree" => {
            let mut rng = Rng(arg.parse().unwrap_or(1));
            // Group by current answer; unanswered agents form their own group.
            let mut groups: BTreeMap<String, Vec<(&String, f64)>> = BTreeMap::new();
            for a in agents {
                let (ans, conf) = s.agents[a]
                    .answer
                    .as_ref()
                    .map(|x| (x.text.clone(), x.confidence))
                    .unwrap_or_default();
                groups.entry(ans).or_default().push((a, conf));
            }
            let mut groups: Vec<Vec<&String>> = groups
                .into_values()
                .map(|mut g| {
                    g.sort_by(|x, y| y.1.total_cmp(&x.1).then(x.0.cmp(y.0)));
                    g.into_iter().map(|(a, _)| a).collect()
                })
                .collect();
            // Repeatedly pair the heads of the two largest groups.
            let mut rest: Vec<&String> = vec![];
            loop {
                groups.retain(|g| !g.is_empty());
                groups.sort_by_key(|g| std::cmp::Reverse(g.len()));
                if groups.len() < 2 {
                    rest.extend(groups.drain(..).flatten());
                    break;
                }
                let a = groups[0].remove(0);
                let b = groups[1].remove(0);
                edges.insert((a.clone(), b.clone()));
                edges.insert((b.clone(), a.clone()));
            }
            for i in (1..rest.len()).rev() {
                rest.swap(i, rng.below(i + 1));
            }
            for pair in rest.chunks(2) {
                if let [a, b] = pair {
                    edges.insert(((*a).clone(), (*b).clone()));
                    edges.insert(((*b).clone(), (*a).clone()));
                }
            }
        }
        "teams" => {
            for (i, team) in arg.split('/').enumerate() {
                let (name, members) = match team.split_once('=') {
                    Some((name, m)) => (name.trim().to_owned(), m),
                    None => (format!("team-{}", i + 1), team),
                };
                check_name("channel", &name)?;
                let members: Vec<&str> = members
                    .split(',')
                    .map(str::trim)
                    .filter(|m| !m.is_empty())
                    .collect();
                if !s.channels.contains_key(&name) {
                    ev.push(channel(&name, format!("team {}", members.join(", "))));
                }
                for m in members {
                    if !s.agents.contains_key(m) {
                        return Err(Error::Invalid(format!("team member {m:?} is not an agent")));
                    }
                    ev.push(link(m, &name, true, true));
                }
            }
            return Ok(ev);
        }
        other => {
            return Err(Error::Invalid(format!(
                "unknown shape {other:?}; use all, isolated, complete, ring, star:HUB, edges:a>b,..., random:K[:SEED], match[:SEED], disagree[:SEED], teams:a,b/c,d"
            )));
        }
    }
    // Directed edges over outboxes.
    let senders: BTreeSet<&String> = edges.iter().map(|(a, _)| a).collect();
    for a in senders {
        let ch = outbox(a);
        if !s.channels.contains_key(&ch) {
            ev.push(channel(&ch, format!("{a}'s outbox")));
        }
        ev.push(link(a, &ch, false, true));
    }
    for (a, b) in &edges {
        ev.push(link(b, &outbox(a), true, false));
    }
    Ok(ev)
}
