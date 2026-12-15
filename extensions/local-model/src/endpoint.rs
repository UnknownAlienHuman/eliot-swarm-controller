use super::{Result, Server};
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    time::Duration,
};

impl Server {
    async fn get(&self, path: &str) -> Result<Value> {
        let response = self
            .client
            .get(format!("{}{path}", self.url))
            .send()
            .await?;
        Ok(serde_json::from_slice(&response.bytes().await?)?)
    }

    pub(super) async fn health(&self) -> (&'static str, Value) {
        let health = match self.get("/health").await {
            Ok(h) => h,
            Err(e) => return ("down", json!({"error":e.to_string()})),
        };
        let state = if health["service"] != "basalt" {
            "not_ready"
        } else if health["loading"] == true || health["status"] == "starting" {
            "loading"
        } else if health["status"] != "ok" {
            "not_ready"
        } else if health["loaded"] == true && health["model"] == self.alias {
            "ready"
        } else {
            let models = self.get("/v1/models").await.unwrap_or_default();
            match models["data"]
                .as_array()
                .and_then(|rows| rows.iter().find(|r| r["id"] == self.alias))
                .and_then(|row| row["status"]["value"].as_str())
            {
                Some("unloaded") => "unloaded",
                Some("loading") => "loading",
                Some("loaded") => "ready",
                _ => "not_ready",
            }
        };
        (state, health)
    }

    pub(super) async fn report(&self, json: bool, lines: Option<usize>) -> Result<u8> {
        let (state, health) = self.health().await;
        let mut report =
            json!({"url":self.url,"model":self.alias,"state":state,"health":health,"owned":false});
        match self.readback() {
            Ok(Some(record)) => {
                let owned = record.owned(self).unwrap_or(false);
                report["owned"] = json!(owned);
                report["instance"] = json!(record);
                if let Some(n) = lines {
                    let path = record.log(self);
                    report["log"] = json!(path);
                    if let Ok(mut file) = File::open(path) {
                        let mut tail = Vec::new();
                        file.seek(SeekFrom::Start(
                            file.metadata()?.len().saturating_sub(16384),
                        ))?;
                        file.take(16384).read_to_end(&mut tail)?;
                        let text = String::from_utf8_lossy(&tail);
                        let mut rows = text.lines().rev().take(n).collect::<Vec<_>>();
                        rows.reverse();
                        report["tail"] = json!(rows);
                    }
                }
            }
            Err(e) => report["ownership_error"] = json!(e.to_string()),
            _ => {}
        }
        if lines.is_some() {
            report["models"] = self.get("/v1/models").await.unwrap_or_default();
        }
        if json || lines.is_some() {
            println!("{}", serde_json::to_string_pretty(&report)?);
        } else {
            println!(
                "{} {} {state} owned={}",
                self.url, self.alias, report["owned"]
            );
        }
        Ok(match state {
            "ready" | "unloaded" => 0,
            _ if lines.is_some() => 1,
            "loading" => 5,
            "down" => 3,
            _ => 1,
        })
    }

    // Exercise only the endpoint. The tool result is fixed and no local file is read.
    pub(super) async fn check(&self) -> Result<()> {
        if self.alias.is_empty() {
            return Err("set the Basalt model alias".into());
        }
        let mut messages = vec![
            json!({"role":"user","content":"Read config/ports.txt with read_file and reply with the API port number."}),
        ];
        let session = ulid::Ulid::generate().to_string();
        for round in 1..=2 {
            let body = json!({"model":self.alias,"messages":messages,"reasoning_effort":"low","max_tokens":2048,
                "tools":[{"type":"function","function":{"name":"read_file","description":"Read a text file",
                "parameters":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}}]});
            let response = self
                .client
                .post(format!("{}/v1/chat/completions", self.url))
                .timeout(Duration::from_secs(600))
                .header("X-Session-Id", &session)
                .header("Content-Type", "application/json")
                .body(serde_json::to_vec(&body)?)
                .send()
                .await?
                .error_for_status()?;
            let reply: Value = serde_json::from_slice(&response.bytes().await?)?;
            let msg = &reply["choices"][0]["message"];
            if round == 2 {
                if !msg["content"].as_str().is_some_and(|s| s.contains("7443")) {
                    return Err("endpoint answer lacks 7443".into());
                }
                println!("endpoint check passed for {} at {}", self.alias, self.url);
                return Ok(());
            }
            let call = &msg["tool_calls"][0];
            if call["function"]["name"] != "read_file" || !call["id"].is_string() {
                return Err("endpoint returned no read_file call".into());
            }
            messages.push(msg.clone());
            messages.push(
                json!({"role":"tool","tool_call_id":call["id"],"content":"api=7443\nadmin=9100\n"}),
            );
        }
        unreachable!()
    }
}
