//! Calling a model for one agent turn.
//!
//! Backends:
//!   claude          Claude Code (`claude -p`) with native JSON-schema output
//!   codex           Codex (`codex exec`) with --output-schema
//!   script:<cmd>    any program: JSON request on stdin, JSON reply on stdout

use std::{path::PathBuf, process::Stdio, time::Duration};

use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::{io::AsyncWriteExt, process::Command};

use crate::error::{Error, Result};

pub struct Call<'a> {
    pub backend: &'a str,
    pub model: Option<&'a str>,
    pub effort: Option<&'a str>,
    pub tools: &'a [String],
    pub cwd: Option<&'a str>,
    pub system: &'a str,
    pub input: &'a str,
    pub schema: &'a Value,
    /// Extra fields passed to script backends (agent name, round, ...).
    pub meta: Value,
    pub timeout: Duration,
}

#[derive(Debug)]
pub struct Reply {
    pub value: Value,
    pub cost_usd: Option<f64>,
    pub tokens: Option<u64>,
    /// Turns the model spent using tools before replying (claude only).
    pub tool_steps: Option<u32>,
    /// Exact model version(s) that served the call (claude only).
    pub model_id: Option<String>,
}

pub fn validate_backend(b: &str) -> Result<()> {
    match b {
        "claude" | "codex" | "join" => Ok(()),
        s if s
            .strip_prefix("script:")
            .is_some_and(|c| !c.trim().is_empty()) =>
        {
            Ok(())
        }
        _ => Err(Error::Invalid(format!(
            "backend {b:?} must be claude, codex, script:<command> or join"
        ))),
    }
}

pub async fn call(c: &Call<'_>) -> Result<Reply> {
    let fut = async {
        match c.backend {
            "claude" => claude(c).await,
            "codex" => codex(c).await,
            "join" => Err(Error::Invalid(
                "this seat is served with `parallax join`, not called directly".into(),
            )),
            s => match s.strip_prefix("script:") {
                Some(cmd) => script(c, cmd).await,
                None => Err(Error::Invalid(format!("unknown backend {s}"))),
            },
        }
    };
    tokio::time::timeout(c.timeout, fut)
        .await
        .map_err(|_| Error::Model(format!("{} timed out after {:?}", c.backend, c.timeout)))?
}

/// Run a command, write stdin, return stdout. Never leak S2 credentials or
/// the parent Claude Code session into agents.
async fn run(mut cmd: Command, stdin: &str, name: &str) -> Result<String> {
    let mut child = cmd
        .env_remove("CLAUDECODE")
        .env_remove("CLAUDE_CODE_ENTRYPOINT")
        .env_remove("S2_ACCESS_TOKEN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| Error::Model(format!("could not start {name}: {e}")))?;
    let mut pipe = child.stdin.take().expect("piped stdin");
    let input = stdin.to_owned();
    let (sent, out) = tokio::join!(
        async move {
            let r = pipe.write_all(input.as_bytes()).await;
            drop(pipe);
            r
        },
        child.wait_with_output()
    );
    let out = out?;
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        let detail = if err.trim().is_empty() {
            &stdout
        } else {
            err.trim()
        };
        return Err(Error::Model(format!(
            "{name} exited with {}: {}",
            out.status,
            clip(detail, 600)
        )));
    }
    sent?;
    Ok(stdout)
}

fn workdir(c: &Call<'_>) -> Result<(PathBuf, Option<tempfile::TempDir>)> {
    match c.cwd {
        Some(d) => Ok((PathBuf::from(d), None)),
        None => {
            // An empty directory keeps project files and instructions out.
            let t = tempfile::tempdir()?;
            Ok((t.path().to_owned(), Some(t)))
        }
    }
}

async fn claude(c: &Call<'_>) -> Result<Reply> {
    let (dir, _guard) = workdir(c)?;
    let mut cmd = Command::new("claude");
    cmd.current_dir(&dir).args([
        "-p",
        "--output-format",
        "json",
        "--permission-mode",
        "dontAsk",
        "--no-session-persistence",
        "--strict-mcp-config",
        "--json-schema",
        &c.schema.to_string(),
        "--system-prompt",
        c.system,
    ]);
    let tools = c.tools.join(",");
    cmd.args(["--tools", &tools]);
    if !tools.is_empty() {
        cmd.args(["--allowedTools", &tools]);
    }
    // Structured output uses one extra turn; tools need room to work.
    let turns = if c.tools.is_empty() { 4 } else { 40 };
    cmd.args(["--max-turns", &turns.to_string()]);
    if let Some(m) = c.model {
        cmd.args(["--model", m]);
    }
    if let Some(e) = c.effort {
        cmd.args(["--effort", e]);
    }
    let out = run(cmd, c.input, "claude").await?;
    let v: Value = parse(&out, "claude")?;
    if v["is_error"].as_bool() == Some(true) {
        return Err(Error::Model(format!(
            "claude reported an error ({}): {}",
            v["subtype"].as_str().unwrap_or("?"),
            clip(v["result"].as_str().unwrap_or(""), 600)
        )));
    }
    let value = match &v["structured_output"] {
        Value::Null => parse(v["result"].as_str().unwrap_or(""), "claude")?,
        s => s.clone(),
    };
    let u = &v["usage"];
    let tokens = [
        "input_tokens",
        "output_tokens",
        "cache_creation_input_tokens",
        "cache_read_input_tokens",
    ]
    .iter()
    .map(|k| u[k].as_u64().unwrap_or(0))
    .sum();
    Ok(Reply {
        value,
        cost_usd: v["total_cost_usd"].as_f64(),
        tokens: Some(tokens),
        // One turn for the reply and one for the structured output; the rest used tools.
        tool_steps: v["num_turns"].as_u64().map(|n| n.saturating_sub(2) as u32),
        model_id: v["modelUsage"]
            .as_object()
            .map(|m| m.keys().cloned().collect::<Vec<_>>().join(",")),
    })
}

async fn codex(c: &Call<'_>) -> Result<Reply> {
    let (dir, _guard) = workdir(c)?;
    let files = tempfile::tempdir()?;
    let schema = files.path().join("schema.json");
    let last = files.path().join("last.txt");
    std::fs::write(&schema, c.schema.to_string())?;
    let mut cmd = Command::new("codex");
    cmd.current_dir(&dir).args([
        "-a",
        "never",
        "exec",
        "--sandbox",
        "read-only",
        "--ephemeral",
        "--skip-git-repo-check",
        "--color",
        "never",
    ]);
    cmd.arg("--output-schema").arg(&schema);
    cmd.arg("--output-last-message").arg(&last);
    if c.tools.is_empty() {
        cmd.args([
            "--ignore-user-config",
            "--disable",
            "shell_tool",
            "--disable",
            "multi_agent",
            "--disable",
            "plugins",
            "-c",
            "web_search=\"disabled\"",
        ]);
    }
    if let Some(m) = c.model {
        cmd.args(["--model", m]);
    }
    let stdout = run(cmd, &format!("{}\n\n{}", c.system, c.input), "codex").await?;
    let text = std::fs::read_to_string(&last).unwrap_or(stdout);
    Ok(Reply {
        value: parse(&text, "codex")?,
        cost_usd: None,
        tokens: None,
        tool_steps: None,
        model_id: None,
    })
}

async fn script(c: &Call<'_>, command: &str) -> Result<Reply> {
    let (dir, _guard) = workdir(c)?;
    let mut cmd = Command::new("sh");
    cmd.current_dir(&dir).args(["-c", command]);
    let request = json!({
        "system": c.system,
        "input": c.input,
        "schema": c.schema,
        "meta": c.meta,
    });
    let out = run(cmd, &request.to_string(), "script").await?;
    Ok(Reply {
        value: parse(&out, "script")?,
        cost_usd: None,
        tokens: None,
        tool_steps: None,
        model_id: None,
    })
}

pub fn clip(s: &str, n: usize) -> String {
    let s = s.trim();
    if s.chars().count() <= n {
        s.to_owned()
    } else {
        format!("{}…", s.chars().take(n).collect::<String>())
    }
}

/// Parse a reply that should be one JSON value. Accept the bare reply, a
/// fenced block, or the outermost `{...}` span; on failure, show the reply.
pub fn parse<T: DeserializeOwned>(text: &str, who: &str) -> Result<T> {
    let text = text.trim();
    let fenced = text.find("```").and_then(|start| {
        let body = &text[start + 3..];
        let body = &body[body.find('\n')? + 1..];
        Some(&body[..body.find("```")?])
    });
    let braced = text
        .find('{')
        .zip(text.rfind('}'))
        .filter(|(a, b)| a < b)
        .map(|(a, b)| &text[a..=b]);
    let mut first = None;
    for candidate in [Some(text), fenced, braced].into_iter().flatten() {
        match serde_json::from_str(candidate.trim()) {
            Ok(v) => return Ok(v),
            Err(e) => {
                first.get_or_insert(e);
            }
        }
    }
    Err(Error::Model(format!(
        "{who} reply was not the expected JSON ({}). Reply began: {:?}",
        first.expect("one candidate"),
        clip(text, 300)
    )))
}

#[cfg(test)]
mod tests {
    use super::parse;
    use serde_json::{Value, json};

    #[test]
    fn parse_accepts_common_wrappers() {
        let want = json!({"vote":"A"});
        for text in [
            r#"{"vote":"A"}"#,
            "```json\n{\"vote\":\"A\"}\n```",
            "```\n{\"vote\":\"A\"}\n```",
            "Here is my decision:\n{\"vote\":\"A\"}\nThanks.",
        ] {
            assert_eq!(parse::<Value>(text, "claude").unwrap(), want, "{text}");
        }
    }

    #[test]
    fn parse_error_shows_the_reply() {
        let e = parse::<Value>("I cannot decide yet.", "claude").unwrap_err();
        assert!(e.to_string().contains("I cannot decide yet."), "{e}");
    }
}
