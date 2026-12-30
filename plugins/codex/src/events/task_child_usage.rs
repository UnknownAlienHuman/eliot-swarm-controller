use super::*;
use eliot_core::{CommandScope, NativeEvent};

#[derive(Default)]
pub(crate) struct TaskChildUsageTracker(HashMap<String, Child>);
struct Child {
    scope: CommandScope,
    parent_turn: String,
    model: Option<String>,
    usage: Option<TurnUsageSnapshots>,
    outcome: Option<&'static str>,
}
impl TaskChildUsageTracker {
    pub(crate) fn observe(
        &mut self,
        root: &str,
        scope: &CommandScope,
        parent_turn: &str,
        method: &str,
        p: &Value,
    ) -> Option<(CommandScope, NativeEvent)> {
        if matches!(method, "thread/started" | "item/started" | "item/completed") {
            let (parent, model, ids) = if method == "thread/started" {
                let t = &p["thread"];
                (
                    t["parentThreadId"].as_str()?,
                    t["model"].as_str(),
                    vec![t["id"].as_str()?],
                )
            } else {
                let item = &p["item"];
                (
                    p["threadId"].as_str()?,
                    item["model"].as_str(),
                    super::children::spawned_threads(item).collect(),
                )
            };
            for id in ids {
                if let Some(child) = self.0.get_mut(id) {
                    if let Some(model) = model {
                        child.model = Some(model.into());
                    }
                    continue;
                }
                let (scope, parent_turn) = if parent == root {
                    (scope.clone(), parent_turn.to_owned())
                } else {
                    let child = self.0.get(parent)?;
                    (child.scope.clone(), child.parent_turn.clone())
                };
                self.0.insert(
                    id.into(),
                    Child {
                        scope,
                        parent_turn,
                        model: model.map(str::to_owned),
                        usage: None,
                        outcome: None,
                    },
                );
            }
            return None;
        }
        let id = p["threadId"].as_str()?;
        let child = self.0.get_mut(id)?;
        let turn = p["turnId"].as_str().or_else(|| p["turn"]["id"].as_str())?;
        match method {
            "turn/started" => {
                child.outcome = None;
                child.usage = None;
            }
            "turn/completed" => {
                child.outcome = Some(match p["turn"]["status"].as_str()? {
                    "completed" => "success",
                    "interrupted" => "interrupted",
                    "failed" => "failure",
                    _ => "unknown",
                })
            }
            "model/rerouted" => child.model = Some(p["toModel"].as_str()?.into()),
            "thread/tokenUsage/updated" => {
                let usage = serde_json::from_value(p["tokenUsage"].clone()).ok()?;
                if !observe_turn_usage(&mut child.usage, &usage) {
                    return None;
                }
            }
            _ => return None,
        }
        let mut data = json!({"turn_id":child.parent_turn,"child_session_id":id,"child_turn_id":turn,
        "state":if child.outcome.is_some(){"completed"}else{"running"}});
        if let Some(model) = &child.model {
            data["effective_model"] = json!(model);
        }
        if let Some(outcome) = child.outcome {
            data["outcome"] = json!(outcome);
        }
        if let Some(usage) = child
            .usage
            .as_ref()
            .and_then(TurnUsageSnapshots::expenditure)
        {
            data["usage"] = json!(usage);
        }
        Some((
            child.scope.clone(),
            NativeEvent {
                kind: "turn.native_child_usage".into(),
                native_id: ulid::Ulid::generate().to_string(),
                data,
                ts: None,
            },
        ))
    }
}
