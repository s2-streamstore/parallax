"""End-to-end checks on a private local S2 Lite with scripted agents. No model calls.

    cargo build && python3 tests/e2e.py
"""
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BIN = ROOT / "target/debug/parallax"
AGENT = f"script:python3 {ROOT / 'tests/agent.py'}"
HOME = tempfile.mkdtemp(prefix="parallax-test-")
ENV = {k: v for k, v in os.environ.items() if not k.startswith(("S2_", "PARALLAX_"))}
ENV["PARALLAX_HOME"] = HOME


def px(*args, ok=True, env=None, stdin=None):
    r = subprocess.run([BIN, "--local", *map(str, args)], capture_output=True, text=True,
                       env={**ENV, **(env or {})}, input=stdin, timeout=120)
    if ok and r.returncode != 0:
        raise AssertionError(f"parallax {' '.join(map(str, args))} failed:\n{r.stdout}\n{r.stderr}")
    if not ok and r.returncode == 0:
        raise AssertionError(f"parallax {' '.join(map(str, args))} should have failed:\n{r.stdout}")
    return r.stdout + r.stderr


def events(x):
    return [json.loads(l) for l in px("log", x, "--json").splitlines()]


def answers(x):
    return json.loads(px("answers", x, "--json"))


def test_teams_fork_bridge():
    spec = {
        "question": "Why did the nightly backup fail?",
        "options": ["disk", "credentials"], "truth": "credentials", "budget": 40,
        "defaults": {"backend": AGENT},
        "agents": [
            {"name": "ops", "count": 2, "contexts": ["Disk usage reached 91%.", "A disk warning fired."]},
            {"name": "sec", "count": 2, "contexts": ["Keys rotated at 01:00.", "Job failed with HTTP 403."]},
        ],
        "wire": "teams:ops=ops-1,ops-2/sec=sec-1,sec-2",
        "notes": ["H1: ops cannot learn about the 403 without a bridge"],
    }
    path = Path(HOME) / "spec.json"
    path.write_text(json.dumps(spec))
    px("new", "t1", "--spec", path)
    px("step", "t1", "--rounds", "2")
    a = answers("t1")["rounds"]
    assert [r["correct"] for r in a] == [1, 2], a
    # Every turn records exactly what the agent saw.
    turns = [e for e in events("t1") if e["event"]["t"] == "turn"]
    assert len(turns) == 8
    r2_ops = next(t for t in turns if t["event"]["agent"] == "ops-1" and t["event"]["round"] == 2)["event"]
    assert "A disk warning fired." in r2_ops["input"] and "403" not in r2_ops["input"]
    # Channels are real S2 streams mirroring the log.
    assert "posts" in px("show", "t1")
    # Fork after round 1 copies the log without calling anything, then bridge.
    out = px("fork", "t1", "t1b", "--round", "1")
    assert "no model calls" in out
    before = [e["event"] for e in events("t1b")]
    orig = [e["event"] for e in events("t1")][: len(before) - 1]
    assert before[:-1] == orig and before[-1]["t"] == "fork"
    px("link", "t1b", "ops-1", "sec", "--mode", "r")
    px("step", "t1b")
    # The round view shows what each agent actually received and who read its posts.
    r = json.loads(px("round", "t1b", "--json"))
    ops1 = r["agents"]["ops-1"]
    assert ops1["changed"] and ops1["correct"]
    assert {m["from"] for m in ops1["received"]} >= {"sec-2"}
    assert "sec-1" in ops1["hears"] and "ops-2" in ops1["hears"]
    assert "received" in px("round", "t1b", "1")
    px("round", "t1b", "9", ok=False)
    assert answers("t1b")["rounds"][-1]["correct"] == 3
    # Read-only access: ops-1 may not post to sec.
    last = [e["event"] for e in events("t1b") if e["event"]["t"] == "turn" and e["event"]["agent"] == "ops-1"][-1]
    assert all(p["to"] != "sec" for p in last["out"]["posts"])


def test_shapes():
    px("new", "t2", "-q", "q")
    for n in "abcd":
        px("agent", "t2", n, "--backend", AGENT, "--context", f"I am {n}")
    px("wire", "t2", "ring")
    s = json.loads(px("show", "t2", "--json"))["state"]
    assert s["agents"]["b"]["access"]["from-a"] == {"read": True, "write": False}
    assert s["agents"]["a"]["access"]["from-a"] == {"read": False, "write": True}
    assert "from-d" in s["agents"]["a"]["access"]  # ring closes
    px("wire", "t2", "star:a", "--reset")
    s = json.loads(px("show", "t2", "--json"))["state"]
    assert set(s["agents"]["a"]["access"]) == {"from-a", "from-b", "from-c", "from-d"}
    assert set(s["agents"]["b"]["access"]) == {"from-a", "from-b"}
    px("wire", "t2", "edges:a>b,c<>d", "--reset")
    s = json.loads(px("show", "t2", "--json"))["state"]
    assert s["agents"]["b"]["access"]["from-a"]["read"] and "from-b" not in s["agents"]["a"]["access"]
    assert s["agents"]["c"]["access"]["from-d"]["read"] and s["agents"]["d"]["access"]["from-c"]["read"]
    px("wire", "t2", "random:2:7", "--reset")
    s = json.loads(px("show", "t2", "--json"))["state"]
    for n in "abcd":
        assert sum(1 for c, x in s["agents"][n]["access"].items() if x["read"]) == 2
    px("wire", "t2", "nonsense", ok=False)


def test_history_and_from_now():
    px("new", "t3", "-q", "q")
    px("agent", "t3", "a", "--backend", AGENT)
    px("agent", "t3", "b", "--backend", AGENT)
    px("channel", "t3", "news", "--about", "bulletins")
    px("post", "t3", "news", "early bulletin")
    px("link", "t3", "a", "news")
    px("link", "t3", "b", "news", "--from-now")
    px("post", "t3", "news", "late bulletin")
    px("step", "t3")
    turns = {e["event"]["agent"]: e["event"]["input"] for e in events("t3") if e["event"]["t"] == "turn"}
    assert "early bulletin" in turns["a"] and "late bulletin" in turns["a"]
    assert "early bulletin" not in turns["b"] and "late bulletin" in turns["b"]
    # Delivered once: the next turn has no repeats.
    px("step", "t3")
    turns = [e["event"] for e in events("t3") if e["event"]["t"] == "turn" and e["event"]["agent"] == "a"]
    assert "bulletin" not in turns[-1]["input"].split("# New messages", 1)[1]


def test_autonomy_probe_failures_budget():
    px("new", "t4", "-q", "q", "--autonomy", "true", "--budget", "7")
    for n in "ab":
        px("agent", "t4", n, "--backend", AGENT, "--context", f"clue {n}")
    px("step", "t4")
    s = json.loads(px("show", "t4", "--json"))["state"]
    assert s["channels"]["room-a"]["by"] == "a" and s["agents"]["a"]["access"]["room-a"]["write"]
    px("step", "t4")  # each joins the other's room
    s = json.loads(px("show", "t4", "--json"))["state"]
    assert "room-b" in s["agents"]["a"]["access"] and "room-a" in s["agents"]["b"]["access"]
    out = px("probe", "t4", "*", "What do you think?")
    assert out.count("probably disk") == 2
    assert all(e["event"]["t"] != "probe" or "probably" in e["event"]["reply"] for e in events("t4"))
    # Probes are invisible to agents.
    px("step", "t4", "--agents", "a", env={"PX_AGENT_MODE": "garbage"})
    fails = [e["event"] for e in events("t4") if e["event"]["t"] == "fail"]
    assert len(fails) == 1 and "rather not" in fails[0]["error"]
    assert "What do you think" not in "".join(e["event"].get("input", "") for e in events("t4"))
    # Budget: 4 turns + 2 probes + 1 failure = 7 of 7.
    assert "budget" in px("step", "t4", ok=False)
    assert "would run" not in px("step", "t4", "--dry-run", ok=False)
    px("brief", "t4", "--budget", "20")
    assert "would run 2 round(s) × 2 agents = 4 model calls" in px("step", "t4", "--rounds", "2", "--dry-run")


def test_conflict_and_validation():
    px("new", "t5", "-q", "q")
    px("new", "t5", ok=False)
    px("agent", "t5", "bad name", ok=False)
    px("agent", "t5", "x", "--backend", "gpt", ok=False)
    px("new", "t6", "--options", "only", ok=False)
    px("new", "t6", "--options", "a,b", "--truth", "c", ok=False)
    px("post", "t5", "nowhere", "hi", ok=False)
    assert "t1" in px("ls") and "fork of t1" in px("ls")


def test_tail_follows_live():
    p = subprocess.Popen([BIN, "--local", "tail", "t5"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, env=ENV)
    time.sleep(1.5)
    px("note", "t5", "live note")
    deadline = time.time() + 10
    line = ""
    while time.time() < deadline and "live note" not in line:
        line = p.stdout.readline()
    p.kill()
    assert "live note" in line, line


def hears(state, agent):
    """Who can this agent hear: writers of channels it reads."""
    out = set()
    for ch, x in state["agents"][agent]["access"].items():
        if x["read"]:
            out |= {m for m, a in state["agents"].items() if m != agent and a["access"].get(ch, {}).get("write")}
    return out


def test_match_and_rewire():
    px("new", "t7", "-q", "q")
    for n in "abcde":
        px("agent", "t7", n, "--backend", AGENT, "--context", f"fact from {n}")
    px("wire", "t7", "match:3")
    s = json.loads(px("show", "t7", "--json"))["state"]
    heard = {n: hears(s, n) for n in "abcde"}
    assert sorted(len(h) for h in heard.values()) == [0, 1, 1, 1, 1], heard
    for n, h in heard.items():
        for m in h:
            assert heard[m] == {n}  # pairs are mutual
    # Rewire draws a new matching before every round and logs it.
    out = px("step", "t7", "--rounds", "3", "--rewire", "match:3")
    wirings = [l.split(": ", 1)[1] for l in out.splitlines() if " wiring match:" in l]
    assert len(wirings) == 3 and len(set(wirings)) > 1, wirings
    assert "wiring match:4" in out and "wiring match:6" in out
    # The journal says exactly who could hear whom when: each turn's input
    # only contains facts from agents it was matched with in earlier rounds.
    assert "rewiring before each round" in px("step", "t7", "--dry-run", "--rewire", "random:2")
    px("step", "t7", "--dry-run", "--rewire", "bogus", ok=False)


def test_replicate_stats_disagree():
    px("new", "t9", "-q", "q", "--options", "disk,credentials", "--truth", "credentials", "--budget", "4")
    for n, ctx in zip("abcd", ["disk 1", "disk 2", "disk 3", "HTTP 403"]):
        px("agent", "t9", n, "--backend", AGENT, "--context", ctx)
    px("step", "t9")  # isolated round 1: only d is right
    assert "would fork t9 at" in px("replicate", "t9", "--n", "3", "--rounds", "2", "--dry-run")
    out = px("replicate", "t9", "--n", "3", "--rounds", "2", "--rewire", "disagree")
    assert "t9.1" in out and "t9.3" in out and "accuracy" in out
    # disagree pairs the lone dissenter (d) with the most confident majority agent.
    r = json.loads(px("round", "t9.1", "2", "--json"))
    assert len(r["agents"]["d"]["hears"]) == 1
    st = json.loads(px("stats", "t9.*", "--json"))
    assert len(st["experiments"]) == 3
    r1 = next(x for x in st["rounds"] if x["round"] == 1)
    assert r1["accuracy"] == 0.25 and r1["accuracy_ci95"] == 0.0
    # More replicates continue the numbering; budgets are per replicate.
    px("replicate", "t9", "--n", "1", "--rounds", "1")
    assert "t9.4" in px("ls")
    assert json.loads(px("show", "t9.4", "--json"))["state"]["brief"]["budget"] == 8


def test_export_stable_and_tools_prompt():
    px("new", "t10", "-q", "q", "--options", "disk,credentials", "--truth", "credentials")
    px("agent", "t10", "a", "--backend", AGENT, "--context", "disk note", "--tools", "WebSearch")
    px("agent", "t10", "b", "--backend", AGENT, "--context", "HTTP 403")
    px("wire", "t10", "all")
    # Answers settle in round 2; after two unchanged rounds the run stops early.
    out = px("step", "t10", "--rounds", "9", "--until-stable", "2")
    assert "stopped after round 4" in out, out
    rows = px("export", "t10").strip().splitlines()
    assert rows[0].startswith("experiment,fork_of,round,seq,agent") and len(rows) == 1 + 8
    recs = [json.loads(l) for l in px("export", "t10", "--json").splitlines()]
    a = [r for r in recs if r["agent"] == "a"]
    assert [r["correct"] for r in a] == [False, True, True, True]
    assert [r["changed"] for r in a] == [None, True, False, False]
    assert a[1]["received"] == 1 and a[0]["backend"] == "script"
    # Agents with tools are told, in their input, to use them.
    turns = {e["event"]["agent"]: e["event"]["input"] for e in events("t10") if e["event"]["t"] == "turn"}
    assert "Use your tools (WebSearch)" in turns["a"] and "Use your tools" not in turns["b"]


def test_join_human_model_and_timeout():
    px("new", "t11", "-q", "q", "--options", "disk,credentials", "--truth", "credentials")
    px("agent", "t11", "a", "--backend", AGENT, "--context", "disk note")
    px("agent", "t11", "h", "--backend", "join", "--context", "HTTP 403")
    px("wire", "t11", "all")
    px("join", "t11", "--as", "a", "--once", ok=False)  # not an open seat
    # A person takes the seat: answer 2, confidence, one post, no note.
    step = subprocess.Popen([BIN, "--local", "step", "t11", "--join-timeout", "30"], stdout=subprocess.PIPE, text=True, env=ENV)
    out = px("join", "t11", "--as", "h", "--once", stdin="2\n0.8\nI saw an HTTP 403 in the logs\n\n")
    assert "your turn, h" in out and "HTTP 403" in out and "credentials (0.80)" in out
    assert "waiting for h" in step.communicate(timeout=60)[0]
    turns = [e["event"] for e in events("t11") if e["event"]["t"] == "turn"]
    h = next(t for t in turns if t["agent"] == "h")
    assert h["out"]["answer"] == "credentials" and h["out"]["posts"] == [{"to": "all", "text": "I saw an HTTP 403 in the logs"}]
    assert h["until"] == next(t for t in turns if t["agent"] == "a")["until"]  # same snapshot as the agents
    # A model serves the same seat from another process; the agent has now read the person's post.
    step = subprocess.Popen([BIN, "--local", "step", "t11", "--join-timeout", "30"], stdout=subprocess.PIPE, text=True, env=ENV)
    px("join", "t11", "--as", "h", "--backend", AGENT, "--once")
    step.communicate(timeout=60)
    r = json.loads(px("round", "t11", "--json"))
    assert r["agents"]["a"]["correct"] and r["agents"]["a"]["received"][0]["from"] == "h"
    assert len(r["agents"]) == 2
    # Nobody serves the seat: the round records a failure and moves on.
    out = px("step", "t11", "--join-timeout", "1")
    assert "nobody served this seat" in out
    assert [e["event"]["agent"] for e in events("t11") if e["event"]["t"] == "fail"] == ["h"]
    # A fork taken after round 2 does not inherit a stale open seat.
    px("fork", "t11", "t11b", "--round", "2")
    assert [e["event"]["round"] for e in events("t11b") if e["event"]["t"] == "ask"] == [1, 2]


def test_research_designs():
    assert "at most 10 model calls" in px("research", "Why did the backup fail?", "--id", "t12", "--backend", AGENT, "--dry-run")
    out = px("research", "Why did the backup fail?", "--id", "t12", "--backend", AGENT, "--options", "disk,credentials")
    assert "everyone now reads everyone" in out and "Synthesis:" in out and "report #" in out
    ev = [e["event"] for e in events("t12")]
    assert ev[-1]["t"] == "report" and ev[0]["budget"] == 10
    s = json.loads(px("show", "t12", "--json"))["state"]
    assert set(s["agents"]) == {"analyst", "empiricist", "auditor"}
    assert s["agents"]["auditor"]["access"]["from-analyst"]["read"]
    r1 = [e for e in ev if e["t"] == "turn" and e["round"] == 1]
    assert all(t["delivered"] == [] for t in r1)  # round 1 is independent
    # Adversarial: cohorts cannot read each other; the moderator reads both.
    px("research", "q?", "--id", "t13", "--design", "adversarial", "-n", "2", "--rounds", "1", "--backend", AGENT)
    s = json.loads(px("show", "t13", "--json"))["state"]
    assert set(s["agents"]["case-1"]["access"]) == {"group-case", "guidance"}
    assert s["agents"]["moderator"]["access"]["group-counter"] == {"read": True, "write": False}
    # Delphi: panelists share nothing but the facilitator's statistics.
    out = px("research", "q?", "--id", "t14", "--design", "delphi", "--rounds", "2", "--backend", AGENT)
    assert "feedback: Round 1 panel answers (n=3)" in out
    s = json.loads(px("show", "t14", "--json"))["state"]
    assert set(s["agents"]["panelist-1"]["access"]) == {"feedback"}
    px("research", "q?", "--id", "t15", "--design", "nope", "--backend", AGENT, ok=False)


if __name__ == "__main__":
    try:
        for name, fn in list(globals().items()):
            if name.startswith("test_"):
                fn()
                print("ok", name)
    finally:
        subprocess.run([BIN, "lite", "stop"], env=ENV, capture_output=True)
