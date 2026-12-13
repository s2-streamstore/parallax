//! `parallax research`: one command from a question to a report.
//!
//! A recipe on the ordinary core, not a separate engine: build an experiment
//! from a fixed design, run its rounds, then record a synthesis that cites
//! the log. Everything it does is in the experiment's stream, so the run can
//! be inspected, forked, replicated or joined like any other.

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use crate::{
    error::{Error, Result},
    journal::{self, Event, State},
    model::{self, Call, clip},
    report, spec,
    store::Store,
    topology, turn,
};

pub struct Opts {
    pub question: String,
    pub id: String,
    /// panel, adversarial or delphi
    pub design: String,
    pub agents: usize,
    pub rounds: u32,
    pub backend: String,
    pub model: Option<String>,
    pub tools: Vec<String>,
    pub options: Vec<String>,
    /// Extra seats for people or remote agents, served with `parallax join`.
    pub seats: Vec<String>,
    pub parallel: usize,
    pub timeout: Duration,
    pub join_wait: Duration,
    pub dry_run: bool,
}

const LENSES: [(&str, &str); 6] = [
    (
        "analyst",
        "Domain analyst. Establish what is actually known: mechanisms, definitions and the primary evidence.",
    ),
    (
        "empiricist",
        "Empiricist. Find the largest and most recent studies or data, including null and negative results.",
    ),
    (
        "auditor",
        "Evidence auditor. Check the claims others would make: quality, bias, conflicts of interest. Verify citations by opening them.",
    ),
    (
        "practitioner",
        "Practitioner. Judge what holds up in real-world use, costs and constraints, not just in principle.",
    ),
    (
        "contrarian",
        "Contrarian. Build the strongest honest case against the emerging consensus, then say how much of it survives.",
    ),
    (
        "historian",
        "Historian. Find precedents and base rates: how have similar questions turned out before?",
    ),
];

fn design(o: &Opts) -> Result<Value> {
    let n = o.agents;
    let seat = |name: &str| json!({"name": name, "backend": "join", "role": "Participant joining from outside."});
    let mut agents: Vec<Value> = vec![];
    let mut channels: Vec<Value> = vec![];
    let mut notes: Vec<String> = vec![];
    let context;
    match o.design.as_str() {
        "panel" => {
            if !(2..=LENSES.len()).contains(&n) {
                return Err(Error::Invalid(format!(
                    "panel needs 2 to {} agents",
                    LENSES.len()
                )));
            }
            for (name, role) in &LENSES[..n] {
                agents.push(json!({"name": name, "role": role}));
            }
            agents.extend(o.seats.iter().map(|s| seat(s)));
            for a in &agents {
                let name = a["name"].as_str().unwrap();
                channels.push(json!({"name": topology::outbox(name), "about": format!("{name}'s findings"), "writers": [name]}));
            }
            context = "Post your findings, with sources, to your outbox every round. In round 1 nobody can read anyone else; from round 2 everyone reads everyone.";
            notes.push("Design: panel. Round 1 independent (outboxes unread), then complete wiring for cross-examination, then a synthesis report.".into());
        }
        "adversarial" => {
            let per = (n / 2).max(1);
            let mut members = [vec![], vec![]];
            for (side, (cohort, role)) in [
                ("case", "Build the strongest honest case for the answer you find best supported. Concede real weaknesses."),
                ("counter", "Build the strongest honest case against the obvious or mainstream answer, or for the best alternative. Concede real weaknesses."),
            ]
            .iter()
            .enumerate()
            {
                for i in 1..=per {
                    let name = format!("{cohort}-{i}");
                    agents.push(json!({"name": name, "role": role}));
                    members[side].push(name);
                }
            }
            for (i, s) in o.seats.iter().enumerate() {
                agents.push(seat(s));
                members[i % 2].push(s.clone());
            }
            agents.push(json!({"name": "moderator", "role": "You read both cohorts but belong to neither. Do not take a side early. In posts, ask each cohort the question that would most change your mind. Your answer is your current synthesis."}));
            let all: Vec<&String> = members.iter().flatten().collect();
            channels.push(json!({"name": "group-case", "about": "the case cohort's private stream", "members": members[0], "readers": ["moderator"]}));
            channels.push(json!({"name": "group-counter", "about": "the counter cohort's private stream", "members": members[1], "readers": ["moderator"]}));
            channels.push(json!({"name": "guidance", "about": "questions from the moderator", "writers": ["moderator"], "readers": all}));
            context = "Two cohorts work in isolation: neither can read the other's stream. A moderator reads both. Post your reasoning and sources to your cohort.";
            notes.push("Design: adversarial cohorts. group-case and group-counter are isolated streams; only the moderator reads across. Then a synthesis report.".into());
        }
        "delphi" => {
            if n < 3 {
                return Err(Error::Invalid("delphi needs at least 3 panelists".into()));
            }
            for i in 1..=n {
                let (_, lens) = LENSES[(i - 1) % LENSES.len()];
                agents.push(json!({"name": format!("panelist-{i}"), "role": format!("Forecasting panelist. Your lens: {lens}")}));
            }
            agents.extend(o.seats.iter().map(|s| seat(s)));
            let names: Vec<&str> = agents.iter().map(|a| a["name"].as_str().unwrap()).collect();
            channels.push(json!({"name": "feedback", "about": "anonymous panel statistics from the facilitator", "readers": names}));
            context = "Delphi method: you answer independently. Between rounds you see only anonymous statistics of the panel's answers in the feedback channel, never who said what. If the question asks for a number or probability, answer with the number first. Revise only if you have a reason to.";
            notes.push("Design: Delphi. Panelists never talk; the facilitator posts the median and range (or tally) to `feedback` after each round. Then a synthesis report.".into());
        }
        other => {
            return Err(Error::Invalid(format!(
                "design {other:?}: use panel, adversarial or delphi"
            )));
        }
    }
    let calls = agents.len() as u32 * o.rounds + 1;
    Ok(json!({
        "question": o.question,
        "options": o.options,
        "context": context,
        "budget": calls,
        "defaults": {"backend": o.backend, "model": o.model, "tools": o.tools},
        "agents": agents,
        "channels": channels,
        "notes": notes,
    }))
}

/// Median and range of the numbers in the panel's answers, or a tally.
fn feedback(s: &State, round: u32) -> String {
    let answers: Vec<&str> = s
        .agents
        .values()
        .filter_map(|a| a.answer.as_ref())
        .map(|a| a.text.as_str())
        .collect();
    let mut nums: Vec<f64> = answers
        .iter()
        .filter_map(|a| {
            let start = a.find(|c: char| c.is_ascii_digit())?;
            let end = a[start..]
                .find(|c: char| !(c.is_ascii_digit() || c == '.'))
                .map_or(a.len(), |e| start + e);
            a[start..end].trim_end_matches('.').parse().ok()
        })
        .collect();
    if nums.len() * 2 > answers.len() && !nums.is_empty() {
        nums.sort_by(|a, b| a.total_cmp(b));
        let mid = nums.len() / 2;
        let median = if nums.len() % 2 == 1 {
            nums[mid]
        } else {
            (nums[mid - 1] + nums[mid]) / 2.0
        };
        format!(
            "Round {round} panel statistics (n={}): median {median}, range {} to {}.",
            nums.len(),
            nums[0],
            nums[nums.len() - 1]
        )
    } else {
        let mut tally = std::collections::BTreeMap::new();
        for a in &answers {
            *tally.entry(clip(a, 80)).or_insert(0) += 1;
        }
        let parts: Vec<String> = tally.iter().map(|(a, n)| format!("{n} × {a}")).collect();
        format!(
            "Round {round} panel answers (n={}): {}.",
            answers.len(),
            parts.join("; ")
        )
    }
}

/// One model call that reads the whole run and writes the report.
pub async fn synthesize(
    store: &Store,
    id: &str,
    backend: &str,
    model: Option<&str>,
    timeout: Duration,
) -> Result<(u64, String)> {
    let s = State::load(store, id).await?;
    let mut text = format!("# Question\n{}\n", s.brief.question);
    if !s.brief.options.is_empty() {
        text.push_str(&format!("Options: {}\n", s.brief.options.join(" | ")));
    }
    text.push_str("\n# Final answers\n");
    for (name, a) in &s.agents {
        if let Some(ans) = &a.answer {
            text.push_str(&format!(
                "- {name} ({}): {} (confidence {:.2})\n",
                clip(&a.def.role, 60),
                ans.text,
                ans.confidence
            ));
        }
    }
    text.push_str(&format!(
        "\n# Answers by round\n{}\n# Messages, oldest first\n",
        report::answers_text(&s)
    ));
    let mut posts: Vec<String> = s
        .posts()
        .into_iter()
        .map(|(seq, _, m)| {
            format!(
                "[#{seq} {}] {}: {}\n",
                m.channel,
                m.from,
                clip(&m.text, 1500)
            )
        })
        .collect();
    // Keep the most recent messages if the run is very long.
    let mut size: usize = posts.iter().map(String::len).sum();
    while size > 120_000 && posts.len() > 1 {
        size -= posts.remove(0).len();
    }
    text.push_str(&posts.concat());
    for r in &s.events {
        if let Event::Turn(t) = &r.value
            && !t.out.memory.trim().is_empty()
            && t.round == s.round
        {
            text.push_str(&format!(
                "[#{} private notes] {}: {}\n",
                r.seq,
                t.agent,
                clip(&t.out.memory, 1200)
            ));
        }
    }
    let answer = if s.brief.options.is_empty() {
        json!({"type": "string"})
    } else {
        json!({"type": "string", "enum": s.brief.options})
    };
    let schema = json!({"type": "object", "properties": {
        "report": {"type": "string"}, "answer": answer, "confidence": {"type": "number", "minimum": 0, "maximum": 1}},
        "required": ["report", "answer", "confidence"], "additionalProperties": false});
    let system = "You are the rapporteur for a multi-agent research run. Write the report for the person who asked the question. \
Lead with the answer. Then the evidence, with sources exactly as the participants cited them; where participants disagreed or were unsure; \
and what would settle it. Cite log positions like #12 for claims. Do not add sources or facts that are not in the record. \
Say plainly if participants did not verify something. Plain Markdown, under 450 words. Reply with the required JSON: report, answer (one line), confidence (0 to 1).";
    let r = model::call(&Call {
        backend,
        model,
        effort: None,
        tools: &[],
        cwd: None,
        system,
        input: &text,
        schema: &schema,
        meta: json!({"experiment": id, "report": true}),
        timeout,
    })
    .await?;
    let report = r.value["report"].as_str().unwrap_or_default().to_owned();
    let seq = journal::append(
        store,
        id,
        &Event::Report {
            by: r.model_id.clone().unwrap_or_else(|| backend.to_owned()),
            text: report.clone(),
            answer: r.value["answer"].as_str().unwrap_or_default().to_owned(),
            confidence: r.value["confidence"].as_f64().unwrap_or(0.0),
            cost_usd: r.cost_usd,
        },
    )
    .await?;
    Ok((seq, report))
}

pub async fn run(store: &Store, o: &Opts) -> Result<()> {
    journal::check_name("experiment", &o.id)?;
    let design = design(o)?;
    let base = State::new(&o.id);
    let events = spec::compile(&base, spec::parse(&design.to_string())?)?;
    let agents = design["agents"].as_array().map(|a| a.len()).unwrap_or(0);
    let plan = format!(
        "{} · {} design · {agents} agents × up to {} rounds + 1 report = at most {} model calls",
        o.id, o.design, o.rounds, design["budget"]
    );
    if o.dry_run {
        println!("would run {plan}");
        for a in design["agents"].as_array().into_iter().flatten() {
            println!(
                "  {}: {}",
                a["name"].as_str().unwrap_or(""),
                clip(a["role"].as_str().unwrap_or(""), 90)
            );
        }
        return Ok(());
    }
    if store.tail(&journal::log_stream(&o.id)).await? > 0 {
        return Err(Error::Invalid(format!(
            "experiment {} already exists",
            o.id
        )));
    }
    journal::commit(store, &base, &events).await?;
    println!("{plan}");
    let started = Instant::now();
    for round in 1..=o.rounds {
        let before = State::load(store, &o.id).await?;
        match (o.design.as_str(), round) {
            ("panel", 2) => {
                let names: Vec<String> = before.agents.keys().cloned().collect();
                let links = topology::compile(&before, "complete", &names)?;
                journal::commit(store, &before, &links).await?;
                println!("round 2: everyone now reads everyone");
            }
            ("delphi", r) if r > 1 => {
                let text = feedback(&before, r - 1);
                println!("feedback: {text}");
                journal::commit(
                    store,
                    &before,
                    &[Event::Post {
                        channel: "feedback".into(),
                        from: "lab".into(),
                        text,
                    }],
                )
                .await?;
            }
            _ => {}
        }
        let opts = turn::StepOpts {
            rounds: 1,
            agents: None,
            parallel: o.parallel,
            timeout: o.timeout,
            dry_run: false,
            quiet: false,
            rewire: None,
            stable: None,
            join_wait: o.join_wait,
        };
        let results = turn::step(store, &o.id, &opts).await?;
        // After everyone has read everyone, an unchanged round means it has settled.
        let moved = results.iter().flat_map(|r| &r.turns).any(|(_, t)| {
            before.agents[&t.agent]
                .answer
                .as_ref()
                .is_none_or(|a| a.text != t.out.answer)
        });
        if round >= 2 && !moved && !before.brief.options.is_empty() {
            println!("settled after round {round}");
            break;
        }
    }
    println!("writing the report…");
    let (seq, text) = synthesize(store, &o.id, &o.backend, o.model.as_deref(), o.timeout).await?;
    let s = State::load(store, &o.id).await?;
    println!("\n{text}\n");
    println!(
        "report #{seq} · {} · {} calls · ${:.4} · {:.0}s · inspect with `parallax log {} --full`",
        o.id,
        s.calls,
        s.cost_usd,
        started.elapsed().as_secs_f64(),
        o.id
    );
    Ok(())
}
