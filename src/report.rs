//! Reading experiments back: compact text for people and agents, JSON for tools.

use std::{collections::BTreeMap, fmt::Write};

use serde_json::{Value, json};

use crate::{
    journal::{Event, State, Turn},
    model::clip,
    store::Record,
};

pub fn turn_line(seq: u64, t: &Turn, s: &State) -> String {
    let mut line = format!("#{seq} r{} {}", t.round, t.agent);
    if !t.out.answer.is_empty() {
        let mark = match s.is_correct(&t.out.answer) {
            Some(true) => " ✓",
            Some(false) => " ✗",
            None => "",
        };
        let _ = write!(
            line,
            " → {} ({:.2}){mark}",
            clip(&t.out.answer, 80),
            t.out.confidence
        );
    }
    for p in &t.out.posts {
        let _ = write!(line, "\n    ▸ {}: {}", p.to, clip(&p.text, 160));
    }
    for o in &t.out.ops {
        let _ = write!(line, "\n    ◆ {} {}", o.op, o.channel);
    }
    if !t.rejected.is_empty() {
        let _ = write!(line, "\n    ✗ rejected: {}", t.rejected.join("; "));
    }
    let has_tools = s
        .agents
        .get(&t.agent)
        .is_some_and(|a| !a.def.tools.is_empty());
    match t.tool_steps {
        Some(0) if has_tools => {
            line.push_str("\n    ⚠ has tools but used none: this answer is from memory")
        }
        Some(n) if n > 0 => {
            let _ = write!(line, "\n    ⚙ {n} tool step(s)");
        }
        _ => {}
    }
    line
}

pub fn event_line(r: &Record<Event>, s: &State, full: bool) -> String {
    let seq = r.seq;
    match &r.value {
        Event::Brief(b) => {
            let mut l = format!("#{seq} brief: {}", clip(&b.question, 200));
            if !b.options.is_empty() {
                let _ = write!(l, " [{}]", b.options.join(" | "));
            }
            if let Some(t) = &b.truth {
                let _ = write!(l, " truth={t}");
            }
            if let Some(n) = b.budget {
                let _ = write!(l, " budget={n}");
            }
            if b.autonomy {
                l.push_str(" autonomy");
            }
            l
        }
        Event::Agent(a) => {
            let mut l = format!(
                "#{seq} agent {} ({}{})",
                a.name,
                a.backend,
                a.model
                    .as_deref()
                    .map(|m| format!(" {m}"))
                    .unwrap_or_default()
            );
            if !a.tools.is_empty() {
                let _ = write!(l, " tools={}", a.tools.join(","));
            }
            if !a.role.is_empty() {
                let _ = write!(l, " role: {}", clip(&a.role, if full { 2000 } else { 100 }));
            }
            if full && !a.context.is_empty() {
                let _ = write!(l, "\n    context: {}", a.context);
            }
            l
        }
        Event::Remove { agent } => format!("#{seq} remove {agent}"),
        Event::Channel {
            name,
            about,
            open,
            by,
        } => format!(
            "#{seq} channel {name}{}{}{}",
            if *open { " (open)" } else { "" },
            by.as_deref()
                .map(|b| format!(" by {b}"))
                .unwrap_or_default(),
            if about.is_empty() {
                String::new()
            } else {
                format!(": {about}")
            }
        ),
        Event::Link {
            agent,
            channel,
            read,
            write,
            from_now,
        } => format!(
            "#{seq} link {agent} {channel} {}{}",
            match (read, write) {
                (true, true) => "rw",
                (true, false) => "r",
                (false, true) => "w",
                _ => "off",
            },
            if *from_now { " from-now" } else { "" }
        ),
        Event::Post {
            channel,
            from,
            text,
        } => format!(
            "#{seq} post {from} ▸ {channel}: {}",
            if full { text.clone() } else { clip(text, 200) }
        ),
        Event::Turn(t) => {
            let mut l = turn_line(seq, t, s);
            if full {
                let _ = write!(
                    l,
                    "\n    memory: {}\n    saw journal < {} · {}ms{}{}\n    ── input ──\n{}",
                    t.out.memory,
                    t.until,
                    t.ms,
                    t.tokens
                        .map(|n| format!(" · {n} tokens"))
                        .unwrap_or_default(),
                    t.cost_usd
                        .map(|c| format!(" · ${c:.4}"))
                        .unwrap_or_default(),
                    indent(&t.input)
                );
            }
            l
        }
        Event::Fail {
            agent,
            round,
            error,
        } => format!(
            "#{seq} r{round} {agent} FAILED: {}",
            if full {
                error.clone()
            } else {
                clip(error, 200)
            }
        ),
        Event::Probe {
            agent,
            question,
            reply,
            confidence,
            ..
        } => format!(
            "#{seq} probe {agent}: {} → {} ({confidence:.2})",
            clip(question, 120),
            if full {
                reply.clone()
            } else {
                clip(reply, 300)
            }
        ),
        Event::Note { text } => format!("#{seq} note: {text}"),
        Event::Ask { agent, round, .. } => format!("#{seq} r{round} seat open for {agent}"),
        Event::Report {
            by,
            text,
            answer,
            confidence,
            ..
        } => format!(
            "#{seq} report by {by}: {} ({confidence:.2})\n{}",
            clip(answer, 200),
            if full { text.clone() } else { clip(text, 400) }
        ),
        Event::Fork { from, at } => format!("#{seq} fork of {from} at #{at}"),
    }
}

fn indent(s: &str) -> String {
    s.lines()
        .map(|l| format!("    │ {l}"))
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn show(s: &State, basin: &str) -> String {
    let mut t = String::new();
    let _ = writeln!(
        t,
        "{} · basin {basin} · stream x/{}/log · {} events",
        s.id, s.id, s.tail
    );
    if let Some((from, at)) = &s.fork {
        let _ = writeln!(t, "forked from {from} at #{at}");
    }
    if !s.brief.question.is_empty() {
        let _ = writeln!(t, "question: {}", s.brief.question.trim());
    }
    if !s.brief.options.is_empty() {
        let _ = writeln!(t, "options: {}", s.brief.options.join(" | "));
    }
    if let Some(truth) = &s.brief.truth {
        let _ = writeln!(t, "truth: {truth} (hidden from agents)");
    }
    let _ = writeln!(
        t,
        "rounds {} · calls {}{} · ${:.4}{}",
        s.round,
        s.calls,
        s.brief.budget.map(|b| format!("/{b}")).unwrap_or_default(),
        s.cost_usd,
        if s.brief.autonomy {
            " · autonomy on"
        } else {
            ""
        }
    );
    let _ = writeln!(t, "\nagents");
    for (name, a) in &s.agents {
        let chans: Vec<String> = a
            .access
            .iter()
            .map(|(c, x)| {
                format!(
                    "{c}{}",
                    match (x.read, x.write) {
                        (true, true) => "",
                        (true, false) => "(r)",
                        (false, true) => "(w)",
                        _ => "",
                    }
                )
            })
            .collect();
        let ans = a.answer.as_ref().map(|x| {
            let mark = match s.is_correct(&x.text) {
                Some(true) => " ✓",
                Some(false) => " ✗",
                None => "",
            };
            format!(" → {} ({:.2}){mark}", clip(&x.text, 60), x.confidence)
        });
        let _ = writeln!(
            t,
            "  {name} [{}{}] turns {}{} · {}{}",
            a.def.backend,
            a.def
                .model
                .as_deref()
                .map(|m| format!(" {m}"))
                .unwrap_or_default(),
            a.turns,
            if a.failures > 0 {
                format!(" (+{} failed)", a.failures)
            } else {
                String::new()
            },
            if chans.is_empty() {
                "no channels".into()
            } else {
                chans.join(" ")
            },
            ans.unwrap_or_default()
        );
    }
    if !s.channels.is_empty() {
        let _ = writeln!(t, "\nchannels");
        for (name, c) in &s.channels {
            let _ = writeln!(
                t,
                "  {name}{} · {} posts · {}{}",
                if c.open { " (open)" } else { "" },
                c.posts,
                s.members(name).join(", "),
                if c.about.is_empty() {
                    String::new()
                } else {
                    format!(" · {}", clip(&c.about, 60))
                }
            );
        }
    }
    let notes: Vec<_> = s
        .events
        .iter()
        .filter_map(|r| match &r.value {
            Event::Note { text } => Some((r.seq, text)),
            _ => None,
        })
        .collect();
    if !notes.is_empty() {
        let _ = writeln!(t, "\nnotes");
        for (seq, n) in notes {
            let _ = writeln!(t, "  #{seq} {}", clip(n, 300));
        }
    }
    t
}

/// Answers by round: per agent, plus tallies and accuracy.
pub fn answers(s: &State) -> Value {
    let mut by_round: BTreeMap<u32, BTreeMap<String, (String, f64)>> = BTreeMap::new();
    for r in &s.events {
        if let Event::Turn(t) = &r.value {
            by_round
                .entry(t.round)
                .or_default()
                .insert(t.agent.clone(), (t.out.answer.clone(), t.out.confidence));
        }
    }
    // Carry each agent's latest answer forward so every round is a full snapshot.
    let mut latest: BTreeMap<String, (String, f64)> = BTreeMap::new();
    let mut rounds = vec![];
    for (round, answers) in by_round {
        latest.extend(answers.clone());
        let mut tally: BTreeMap<String, usize> = BTreeMap::new();
        for (a, _) in latest.values() {
            *tally.entry(a.clone()).or_default() += 1;
        }
        let correct = s.brief.truth.as_ref().map(|_| {
            latest
                .values()
                .filter(|(a, _)| s.is_correct(a) == Some(true))
                .count()
        });
        let mean_conf = latest.values().map(|(_, c)| c).sum::<f64>() / latest.len().max(1) as f64;
        rounds.push(json!({
            "round": round,
            "answered_this_round": answers.len(),
            "agents": latest.iter().map(|(k, (a, c))| (k.clone(), json!({"answer": a, "confidence": c}))).collect::<BTreeMap<_, _>>(),
            "tally": tally,
            "correct": correct,
            "of": latest.len(),
            "mean_confidence": (mean_conf * 1000.0).round() / 1000.0,
        }));
    }
    json!({"experiment": s.id, "truth": s.brief.truth, "rounds": rounds})
}

pub fn answers_text(s: &State) -> String {
    let v = answers(s);
    let mut t = String::new();
    let rounds = v["rounds"].as_array().cloned().unwrap_or_default();
    if rounds.is_empty() {
        return format!("{}: no turns yet\n", s.id);
    }
    let _ = writeln!(
        t,
        "{}{}",
        s.id,
        s.brief
            .truth
            .as_deref()
            .map(|x| format!(" (truth: {x})"))
            .unwrap_or_default()
    );
    for r in &rounds {
        let tally: Vec<String> = r["tally"]
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, n)| format!("{} ×{n}", clip(k, 50)))
            .collect();
        let _ = writeln!(
            t,
            "  r{}: {}{} · mean conf {}",
            r["round"],
            tally.join(", "),
            r["correct"]
                .as_u64()
                .map(|c| format!(" · {c}/{} correct", r["of"]))
                .unwrap_or_default(),
            r["mean_confidence"]
        );
    }
    let last = rounds.last().unwrap();
    for (agent, a) in last["agents"].as_object().unwrap() {
        let _ = writeln!(
            t,
            "    {agent}: {} ({})",
            clip(a["answer"].as_str().unwrap_or(""), 140),
            a["confidence"]
        );
    }
    t
}

/// Who can `agent` hear in this state: writers of channels it reads.
fn hears(s: &State, agent: &str) -> Vec<String> {
    let Some(a) = s.agents.get(agent) else {
        return vec![];
    };
    let mut out: Vec<String> = a
        .access
        .iter()
        .filter(|(_, x)| x.read)
        .flat_map(|(ch, _)| {
            s.agents
                .iter()
                .filter(|(m, b)| *m != agent && b.access.get(ch).is_some_and(|x| x.write))
                .map(|(m, _)| m.clone())
                .collect::<Vec<_>>()
        })
        .collect();
    out.sort();
    out.dedup();
    out
}

/// One round as an experimenter sees it: the wiring at the start, what
/// each agent actually received, how its answer moved, and who it reached.
pub fn round(s: &State, wanted: Option<u32>) -> Option<Value> {
    let r = wanted.unwrap_or(s.round);
    let turns: Vec<(u64, &Turn)> = s
        .events
        .iter()
        .filter_map(|e| match &e.value {
            Event::Turn(t) if t.round == r => Some((e.seq, t)),
            _ => None,
        })
        .collect();
    let failed: Vec<&str> = s
        .events
        .iter()
        .filter_map(|e| match &e.value {
            Event::Fail { agent, round, .. } if *round == r => Some(agent.as_str()),
            _ => None,
        })
        .collect();
    let until = turns.iter().map(|(_, t)| t.until).min()?;
    let before = s.at(until);
    // Posts made this round are read by whoever is wired at the next round.
    let next = s
        .events
        .iter()
        .find_map(|e| match &e.value {
            Event::Turn(t) if t.round == r + 1 => Some(t.until),
            _ => None,
        })
        .unwrap_or(s.tail);
    let after = s.at(next);
    let posts = s.posts();
    let mut agents = BTreeMap::new();
    for (seq, t) in &turns {
        let refs: Vec<(u64, usize)> = match &t.delivered {
            Some(d) => d.clone(),
            None => s
                .at(t.until)
                .inbox(&t.agent)
                .0
                .iter()
                .map(|m| (m.seq, m.i))
                .collect(),
        };
        let received: Vec<Value> = refs
            .iter()
            .filter_map(|(q, i)| posts.iter().find(|(pq, pi, _)| pq == q && pi == i))
            .map(|(q, _, m)| json!({"from": m.from, "channel": m.channel, "seq": q, "text": clip(&m.text, 160)}))
            .collect();
        let prev = before.agents.get(&t.agent).and_then(|a| a.answer.clone());
        let sent: Vec<Value> = t
            .out
            .posts
            .iter()
            .map(|p| {
                let readers: Vec<String> = after
                    .agents
                    .iter()
                    .filter(|(m, a)| *m != &t.agent && a.access.get(&p.to).is_some_and(|x| x.read))
                    .map(|(m, _)| m.clone())
                    .collect();
                json!({"to": p.to, "readers": readers})
            })
            .collect();
        agents.insert(
            t.agent.clone(),
            json!({
                "seq": seq,
                "hears": hears(&before, &t.agent),
                "received": received,
                "omitted": t.omitted,
                "previous": prev.as_ref().map(|p| json!({"answer": p.text, "confidence": p.confidence})),
                "answer": t.out.answer,
                "confidence": t.out.confidence,
                "changed": prev.as_ref().is_some_and(|p| p.text != t.out.answer),
                "correct": s.is_correct(&t.out.answer),
                "sent": sent,
                "rejected": t.rejected,
            }),
        );
    }
    let correct = s.brief.truth.as_ref().map(|_| {
        agents
            .values()
            .filter(|a| a["correct"] == json!(true))
            .count()
    });
    Some(json!({
        "experiment": s.id,
        "round": r,
        "until": until,
        "agents": agents,
        "failed": failed,
        "correct": correct,
        "of": turns.len(),
    }))
}

pub fn round_text(v: &Value) -> String {
    let mut t = String::new();
    let agents = v["agents"].as_object().cloned().unwrap_or_default();
    let changed = agents
        .values()
        .filter(|a| a["changed"] == json!(true))
        .count();
    let _ = writeln!(
        t,
        "{} round {} · saw log < #{}{} · {} changed answer",
        v["experiment"].as_str().unwrap_or(""),
        v["round"],
        v["until"],
        v["correct"]
            .as_u64()
            .map(|c| format!(" · {c}/{} correct", v["of"]))
            .unwrap_or_default(),
        changed
    );
    for (name, a) in &agents {
        let mark = match a["correct"].as_bool() {
            Some(true) => " ✓",
            Some(false) => " ✗",
            None => "",
        };
        let ans = a["answer"].as_str().unwrap_or("");
        let moved = match a["previous"]["answer"].as_str() {
            Some(p) if p != ans => format!("{} → {}", clip(p, 40), clip(ans, 40)),
            _ => clip(ans, 60),
        };
        let conf = match a["previous"]["confidence"].as_f64() {
            Some(p) => format!("{p:.2}→{:.2}", a["confidence"].as_f64().unwrap_or(0.0)),
            None => format!("{:.2}", a["confidence"].as_f64().unwrap_or(0.0)),
        };
        let hears: Vec<&str> = a["hears"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|x| x.as_str())
            .collect();
        let _ = writeln!(
            t,
            "  {name} #{} · {moved}{mark} ({conf}) · hears {}",
            a["seq"],
            if hears.is_empty() {
                "nobody".into()
            } else {
                hears.join(",")
            }
        );
        let got = a["received"].as_array().unwrap();
        if got.is_empty() {
            let _ = writeln!(t, "      received nothing");
        }
        for m in got {
            let _ = writeln!(
                t,
                "      ← {} [{} #{}] {}",
                m["from"].as_str().unwrap_or(""),
                m["channel"].as_str().unwrap_or(""),
                m["seq"],
                m["text"].as_str().unwrap_or("")
            );
        }
        if a["omitted"].as_u64().unwrap_or(0) > 0 {
            let _ = writeln!(
                t,
                "      ({} older messages dropped: inbox full)",
                a["omitted"]
            );
        }
        for p in a["sent"].as_array().unwrap() {
            let readers: Vec<&str> = p["readers"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|x| x.as_str())
                .collect();
            let _ = writeln!(
                t,
                "      → {} read by {}",
                p["to"].as_str().unwrap_or(""),
                if readers.is_empty() {
                    "NOBODY".into()
                } else {
                    readers.join(",")
                }
            );
        }
        if a["sent"].as_array().unwrap().is_empty() {
            let _ = writeln!(t, "      posted nothing");
        }
    }
    for f in v["failed"].as_array().unwrap() {
        let _ = writeln!(t, "  {} FAILED this round", f.as_str().unwrap_or(""));
    }
    t
}

/// 95% two-sided t critical value for `df` degrees of freedom.
fn t95(df: usize) -> f64 {
    const T: [f64; 10] = [
        12.706, 4.303, 3.182, 2.776, 2.571, 2.447, 2.365, 2.306, 2.262, 2.228,
    ];
    match df {
        0 => f64::NAN,
        1..=10 => T[df - 1],
        11..=15 => 2.15,
        16..=20 => 2.09,
        21..=30 => 2.05,
        _ => 1.96,
    }
}

/// Mean and 95% confidence half-width over replicates.
fn mean_ci(xs: &[f64]) -> (f64, f64) {
    let n = xs.len() as f64;
    let mean = xs.iter().sum::<f64>() / n;
    if xs.len() < 2 {
        return (mean, f64::NAN);
    }
    let var = xs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0);
    (mean, t95(xs.len() - 1) * (var / n).sqrt())
}

/// Pool experiments (replicates of one condition) by round: accuracy,
/// unanimity and confidence as mean ± 95% CI across experiments.
pub fn stats(states: &[State]) -> Value {
    let per: Vec<Value> = states.iter().map(answers).collect();
    let max_round = per
        .iter()
        .flat_map(|v| v["rounds"].as_array().cloned().unwrap_or_default())
        .filter_map(|r| r["round"].as_u64())
        .max()
        .unwrap_or(0);
    let mut rounds = vec![];
    for r in 1..=max_round {
        let snaps: Vec<&Value> = per
            .iter()
            .filter_map(|v| {
                v["rounds"]
                    .as_array()?
                    .iter()
                    .find(|x| x["round"].as_u64() == Some(r))
            })
            .collect();
        if snaps.is_empty() {
            continue;
        }
        let acc: Vec<f64> = snaps
            .iter()
            .filter_map(|x| Some(x["correct"].as_f64()? / x["of"].as_f64()?.max(1.0)))
            .collect();
        let unanimous: Vec<f64> = snaps
            .iter()
            .filter_map(|x| {
                Some(if x["correct"].as_u64()? == x["of"].as_u64()? {
                    1.0
                } else {
                    0.0
                })
            })
            .collect();
        let conf: Vec<f64> = snaps
            .iter()
            .filter_map(|x| x["mean_confidence"].as_f64())
            .collect();
        let round3 = |x: f64| (x * 1000.0).round() / 1000.0;
        let (a, a_ci) = if acc.is_empty() {
            (f64::NAN, f64::NAN)
        } else {
            mean_ci(&acc)
        };
        let (c, c_ci) = mean_ci(&conf);
        rounds.push(json!({
            "round": r,
            "n": snaps.len(),
            "accuracy": round3(a),
            "accuracy_ci95": round3(a_ci),
            "all_correct": round3(unanimous.iter().sum::<f64>() / unanimous.len().max(1) as f64),
            "confidence": round3(c),
            "confidence_ci95": round3(c_ci),
        }));
    }
    json!({"experiments": states.iter().map(|s| s.id.clone()).collect::<Vec<_>>(), "rounds": rounds})
}

pub fn stats_text(label: &str, v: &Value) -> String {
    let mut t = String::new();
    let n = v["experiments"].as_array().map(|a| a.len()).unwrap_or(0);
    let _ = writeln!(t, "{label} (n={n})");
    for r in v["rounds"].as_array().cloned().unwrap_or_default() {
        let ci = |k: &str| {
            r[k].as_f64()
                .filter(|x| x.is_finite())
                .map(|x| format!(" ±{:.0}", x * 100.0))
                .unwrap_or_default()
        };
        let _ = writeln!(
            t,
            "  r{}: accuracy {:.0}%{} · all correct {:.0}% · confidence {:.2}{}{}",
            r["round"],
            r["accuracy"].as_f64().unwrap_or(f64::NAN) * 100.0,
            ci("accuracy_ci95"),
            r["all_correct"].as_f64().unwrap_or(0.0) * 100.0,
            r["confidence"].as_f64().unwrap_or(0.0),
            r["confidence_ci95"]
                .as_f64()
                .filter(|x| x.is_finite())
                .map(|x| format!(" ±{x:.2}"))
                .unwrap_or_default(),
            if r["n"].as_u64() != Some(n as u64) {
                format!(" (n={})", r["n"])
            } else {
                String::new()
            }
        );
    }
    t
}

/// One row per turn across experiments, for analysis elsewhere.
pub fn export(states: &[State], json_lines: bool) -> String {
    const COLS: [&str; 19] = [
        "experiment",
        "fork_of",
        "round",
        "seq",
        "agent",
        "backend",
        "model",
        "model_id",
        "answer",
        "confidence",
        "correct",
        "changed",
        "received",
        "omitted",
        "posts",
        "tool_steps",
        "tokens",
        "cost_usd",
        "ms",
    ];
    let mut out = String::new();
    if !json_lines {
        let _ = writeln!(out, "{}", COLS.join(","));
    }
    for s in states {
        let mut last: BTreeMap<&str, &str> = BTreeMap::new();
        // Agents may have been redefined or removed; use the definition current at each turn.
        let mut defs: BTreeMap<&str, &crate::journal::AgentDef> = BTreeMap::new();
        for r in &s.events {
            if let Event::Agent(d) = &r.value {
                defs.insert(&d.name, d);
            }
            let Event::Turn(t) = &r.value else { continue };
            let def = defs.get(t.agent.as_str());
            let row = json!({
                "experiment": s.id,
                "fork_of": s.fork.as_ref().map(|(f, _)| f.clone()),
                "round": t.round,
                "seq": r.seq,
                "agent": t.agent,
                "backend": def.map(|d| d.backend.split(':').next().unwrap_or("").to_owned()),
                "model": def.and_then(|d| d.model.clone()),
                "model_id": t.model_id,
                "answer": t.out.answer,
                "confidence": t.out.confidence,
                "correct": s.is_correct(&t.out.answer),
                "changed": last.get(t.agent.as_str()).map(|p| *p != t.out.answer),
                "received": t.delivered.as_ref().map(|d| d.len()),
                "omitted": t.omitted,
                "posts": t.out.posts.len(),
                "tool_steps": t.tool_steps,
                "tokens": t.tokens,
                "cost_usd": t.cost_usd,
                "ms": t.ms,
            });
            last.insert(&t.agent, &t.out.answer);
            if json_lines {
                let _ = writeln!(out, "{row}");
            } else {
                let cells: Vec<String> = COLS
                    .iter()
                    .map(|c| match &row[*c] {
                        Value::Null => String::new(),
                        Value::String(x) => format!("\"{}\"", x.replace('"', "\"\"")),
                        v => v.to_string(),
                    })
                    .collect();
                let _ = writeln!(out, "{}", cells.join(","));
            }
        }
    }
    out
}
