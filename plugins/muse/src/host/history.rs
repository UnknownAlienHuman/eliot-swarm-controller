use super::*;
use crate::events::{TurnFacts, turn_native_error};
use crate::native::types::{
    NativeItemCompletedNotification, NativeLastTurn,
    NativeSessionReasoningEffortChangedNotification, NativeTurnCompletedNotification,
    NativeTurnStartedNotification, NativeTurnTerminal, NativeUnframedViewEvent,
};
use eliot_plugin::resume::ResumePreflight;

pub(super) async fn read_owned_session_value(
    client: &NativeClient,
    session_id: &str,
    deadline: Instant,
) -> Result<Value> {
    let value = client
        .call(
            "session/read",
            serde_json::to_value(NativeSessionReadParams {
                session_id: session_id.to_owned(),
                exclude_items: Some(true),
            })
            .map_err(|_| {
                Error::new(
                    ErrorCode::Internal,
                    "Muse session/read params could not be encoded",
                )
            })?,
            deadline,
        )
        .await?;
    let owned = value
        .get("session")
        .and_then(|session| session.get("sessionId"))
        .and_then(Value::as_str);
    if owned != Some(session_id) {
        return Err(Error::new(
            ErrorCode::SourceIntegrity,
            "Muse session/read returned another native session",
        ));
    }
    Ok(value)
}

async fn read_owned_session_at(
    client: &NativeClient,
    session_id: &str,
    deadline: Instant,
) -> Result<NativeSessionReadResult> {
    let value = read_owned_session_value(client, session_id, deadline).await?;
    serde_json::from_value(value).map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "Muse session/read response was invalid",
        )
    })
}

pub(super) async fn read_owned_session(
    client: &NativeClient,
    session_id: &str,
) -> Result<NativeSessionReadResult> {
    read_owned_session_at(client, session_id, Instant::now() + RPC_TIMEOUT).await
}

/// One backward `view/page` fetch. The page itself is in ascending order.
pub(super) async fn read_backward_page(
    client: &NativeClient,
    session_id: &str,
    cursor: Option<String>,
) -> Result<NativeViewPageResult> {
    read_view_page(client, session_id, "backward", cursor, None).await
}

pub(super) async fn read_start_by_command(
    client: &NativeClient,
    session_id: &str,
    command_id: &str,
    deadline: Instant,
) -> Option<String> {
    if Instant::now() >= deadline {
        return None;
    }
    let mut cursor = None;
    let mut seen = HashSet::new();
    for _ in 0..MAX_VIEW_PAGES {
        let page = read_view_page(client, session_id, "backward", cursor, Some(deadline))
            .await
            .ok()?;
        if Instant::now() >= deadline {
            return None;
        }
        for event in page
            .events
            .into_iter()
            .filter(|event| event.method == "turn/started")
        {
            let Ok(start) = serde_json::from_value::<NativeTurnStartedNotification>(event.params)
            else {
                continue;
            };
            if start.session_id == session_id
                && start.command_id == command_id
                && !start.turn_id.trim().is_empty()
            {
                return (Instant::now() < deadline).then_some(start.turn_id);
            }
        }
        cursor = Some(
            page.next_cursor
                .filter(|next| !next.is_empty() && seen.insert(next.clone()))?,
        );
    }
    None
}

/// A delivery gap has exclusive, opaque bounds. Admit a contiguous range
/// only after seeing the live successor. Never guess a numeric cursor.
pub(crate) async fn read_view_gap(
    client: &NativeClient,
    gap: &crate::native::types::NativeViewGapNotification,
    deadline: Instant,
) -> Option<Vec<NativeUnframedViewEvent>> {
    if gap.after.trim().is_empty() || gap.next.trim().is_empty() || gap.after == gap.next {
        return None;
    }
    let mut cursor = gap.after.clone();
    let mut seen = HashSet::new();
    let mut missing = Vec::new();
    for _ in 0..MAX_VIEW_PAGES {
        if !seen.insert(cursor.clone()) || Instant::now() >= deadline {
            return None;
        }
        let page = read_view_page(
            client,
            &gap.session_id,
            "forward",
            Some(cursor),
            Some(deadline),
        )
        .await
        .ok()?;
        for event in page.events {
            if event.params["sessionId"] != gap.session_id || event.method == "view/gap" {
                return None;
            }
            let at = event.params["viewCursor"].as_str()?;
            if at == gap.next {
                return (Instant::now() < deadline).then_some(missing);
            }
            if at.trim().is_empty() || at == gap.after {
                return None;
            }
            missing.push(event);
        }
        cursor = page.next_cursor.filter(|id| !id.is_empty())?;
    }
    None
}

async fn read_view_page(
    client: &NativeClient,
    session_id: &str,
    direction: &str,
    cursor: Option<String>,
    deadline: Option<Instant>,
) -> Result<NativeViewPageResult> {
    let params = NativeViewPageParams {
        session_id: session_id.to_owned(),
        limit: VIEW_PAGE_SIZE,
        direction: Some(direction.to_owned()),
        cursor,
    };
    let page_deadline = Instant::now() + RPC_TIMEOUT;
    let deadline = deadline.map_or(page_deadline, |deadline| deadline.min(page_deadline));
    serde_json::from_value(
        client
            .call(
                "view/page",
                serde_json::to_value(params).map_err(|_| {
                    Error::new(
                        ErrorCode::Internal,
                        "Muse view/page params could not be encoded",
                    )
                })?,
                deadline,
            )
            .await?,
    )
    .map_err(|_| {
        Error::new(
            ErrorCode::NativeReadback,
            "Muse view/page response was invalid",
        )
    })
}

/// Read the newest effort report after the start or resume reply's view head.
/// An older setting in the retained history cannot contradict the new setter.
pub(super) async fn read_effective_reasoning_effort(
    client: &NativeClient,
    session_id: &str,
    start_cursor: &str,
) -> Result<Option<String>> {
    let response = read_view_page(
        client,
        session_id,
        "forward",
        Some(start_cursor.to_owned()),
        None,
    )
    .await?;
    for event in response.events.iter().rev() {
        if event.method.as_str() != "session/reasoningEffortChanged" {
            continue;
        }
        let changed: NativeSessionReasoningEffortChangedNotification =
            serde_json::from_value(event.params.clone()).map_err(|_| {
                Error::new(
                    ErrorCode::NativeReadback,
                    "Muse view session/reasoningEffortChanged did not match the 1.4 schema",
                )
            })?;
        if changed.session_id != session_id {
            continue;
        }
        return Ok(Some(changed.reasoning_effort));
    }
    Ok(None)
}

/// Accepting `idle`/`notLoaded` here is NOT proof the generation-1 host is
/// gone (muse.md: "`notLoaded` alone does not prove session closure"). Eliot
/// guarantees the old generation is terminal before this plugin ever runs:
/// the Store admits resume only for a Stopped/Failed/Lost generation with no
/// active turn (`crates/eliot-store/src/admission.rs`, resume arm), rechecks
/// that gate at dispatch (`crates/eliot-store/src/dispatch.rs`, resume arm),
/// and refuses while a stop is still in flight. The preflight only checks the
/// retained session is resumable by this new generation.
pub(super) async fn verify_resume_preflight(
    client: &NativeClient,
    session_id: &str,
    retained_turn: Option<&str>,
    retained_unknown: bool,
    is_task: bool,
) -> Result<()> {
    let readback = read_owned_session(client, session_id).await?;
    if let Some(reason) = readback.history.unavailable_reason() {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            format!("Muse retained view is unavailable ({})", reason.label()),
        ));
    }
    let session = readback.session;
    // A Task records no retained turn: fail its gate before any paging.
    // `is_task` is explicit, never inferred from None: a turn-less chat
    // must never take this arm.
    if is_task
        && (!matches!(session.status.as_str(), "idle" | "notLoaded")
            || session.active_turn_id.is_some())
    {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "Muse Task retained session is not proven idle with readable history",
        ));
    }
    // The turn counter proves the no-turn case exactly: no scan. With no
    // retained turn there is nothing to page for, so the shared decision
    // refuses unless the counter proves no native turn ran.
    let newest_turn = if session.turn_count == Some(0) || (retained_turn.is_none() && !is_task) {
        None
    } else {
        let last_turn = readback.last_turn.as_ref();
        read_newest_resume_turn(client, session_id, retained_turn, last_turn).await?
    };
    // NOTE: no Store-recorded Task turn exists here to compare against
    // (TaskAttemptStartParams carries no turn id; widening that contract
    // is a separate scope). A proven terminal newest turn stays the check.
    if is_task && newest_turn.as_ref().is_some_and(|(_, terminal)| *terminal) {
        return Ok(());
    }
    ResumePreflight {
        vendor: "Muse",
        subject: "session",
        runtime_resumable: matches!(session.status.as_str(), "idle" | "notLoaded"),
        retained_turn,
        retained_unknown,
        newest_turn: newest_turn
            .as_ref()
            .map(|(id, terminal)| (id.as_str(), *terminal)),
        active_turn: session
            .active_turn_id
            .is_some_and(|turn| !turn.trim().is_empty()),
        proves_no_turn: session.turn_count == Some(0),
    }
    .verify()?;
    Ok(())
}

/// Newest scoped turn for a resume preflight, paging back to its boundary.
/// Terminal proof comes only from an exact, complete `turn/completed` event;
/// the native finished-turn summary covers a known terminal whose completion
/// the view omits. The first boundary found is the newest one: never skip a
/// start to an older terminal, and stop on a repeated cursor. Skip exactly
/// the proved cancelled tail of a background-terminal drain; any additional
/// or ambiguous turn stays the readback.
async fn read_newest_resume_turn(
    client: &NativeClient,
    session_id: &str,
    retained_turn: Option<&str>,
    last_turn: Option<&NativeLastTurn>,
) -> Result<Option<(String, bool)>> {
    let deadline = Instant::now() + RPC_TIMEOUT;
    let mut cursor = None;
    let mut seen = HashSet::new();
    loop {
        let newest_page = cursor.is_none();
        let page = read_view_page(client, session_id, "backward", cursor, Some(deadline)).await?;
        if let Some((turn_id, terminal)) = latest_native_turn_in_events(&page.events, session_id)? {
            if terminal {
                if let Some(retained) = retained_turn
                    && turn_id != retained
                    && newest_page
                    && prove_cancelled_background_wake_tail(
                        &page.events,
                        session_id,
                        retained,
                        &turn_id,
                    )
                {
                    return Ok(Some((retained.to_owned(), true)));
                }
                return Ok(Some((turn_id, true)));
            }
            if last_turn.as_ref().is_some_and(|last| {
                last.turn_id == turn_id && last.terminal != NativeTurnTerminal::Other
            }) {
                return Ok(Some((turn_id, true)));
            }
            return Ok(Some((turn_id, false)));
        }
        cursor = page
            .next_cursor
            .filter(|next| !next.is_empty() && seen.insert(next.clone()));
        if cursor.is_none() {
            return Ok(None);
        }
    }
}

/// Newest scoped turn, with terminal proof only from an exact, complete
/// `turn/completed` event. A start without its terminal is not proof.
pub(super) fn latest_native_turn_in_events(
    events: &[NativeUnframedViewEvent],
    session_id: &str,
) -> Result<Option<(String, bool)>> {
    for event in events.iter().rev() {
        match event.method.as_str() {
            "turn/completed" => {
                if let Some(completed) = view_terminal(event, session_id, None)? {
                    return Ok(Some((completed.turn_id, true)));
                }
            }
            "turn/started" => {
                let started: NativeTurnStartedNotification =
                    serde_json::from_value(event.params.clone()).map_err(|_| {
                        Error::new(
                            ErrorCode::NativeReadback,
                            "Muse view turn/started did not match the 1.4 schema",
                        )
                    })?;
                if started.session_id != session_id {
                    continue;
                }
                if started.turn_id.trim().is_empty() {
                    return Err(Error::new(
                        ErrorCode::NativeReadback,
                        "Muse view turn/started omitted its exact turn",
                    ));
                }
                return Ok(Some((started.turn_id, false)));
            }
            _ => {}
        }
    }
    Ok(None)
}

/// View callers share the live DTO checks plus exact correlation. A newer
/// open enum member can prove terminality without becoming a known result.
fn view_terminal(
    event: &NativeUnframedViewEvent,
    session_id: &str,
    turn_id: Option<&str>,
) -> Result<Option<NativeTurnCompletedNotification>> {
    let observed_id = |field: &str| {
        event.params[field]
            .as_str()
            .filter(|id| !id.trim().is_empty())
    };
    if observed_id("sessionId").is_some_and(|observed| observed != session_id)
        || turn_id.is_some_and(|turn| observed_id("turnId").is_some_and(|id| id != turn))
    {
        return Ok(None);
    }
    let completed =
        NativeTurnCompletedNotification::decode(&event.params, ErrorCode::NativeReadback)?;
    if !completed.has_terminal_proof() {
        return Err(Error::new(
            ErrorCode::NativeReadback,
            "Muse failed view terminal omitted its structured error",
        ));
    }
    Ok(Some(completed))
}

/// A native wake during shutdown can append a cancelled turn after the
/// Store's last work turn. Recognize only a complete background-terminal
/// wake in the same page, with no intervening input or tool work.
fn prove_cancelled_background_wake_tail(
    events: &[NativeUnframedViewEvent],
    session_id: &str,
    retained_turn: &str,
    newest_turn: &str,
) -> bool {
    let [prefix @ .., started, drained, attempt, completed] = events else {
        return false;
    };
    let owned_session =
        |event: &NativeUnframedViewEvent| event.params["sessionId"].as_str() == Some(session_id);
    let wake_event = |event: &NativeUnframedViewEvent, method: &str| {
        event.method == method
            && owned_session(event)
            && event.params["turnId"].as_str() == Some(newest_turn)
    };
    // The native receipt names the specific run that drained the background
    // completion item. It must appear between start and the model attempt.
    if !wake_event(started, "turn/started")
        || started.params["commandId"].as_str() != Some(newest_turn)
        || drained.method != "backgroundTerminal/inboxItemDrained"
        || !owned_session(drained)
        || drained.params["deliveryVisible"].as_bool() != Some(true)
        || !drained.params["itemId"]
            .as_str()
            .is_some_and(|id| !id.trim().is_empty())
        || drained
            .params
            .pointer("/drainTargetRunStream/kind")
            .and_then(Value::as_str)
            != Some("run")
        || drained
            .params
            .pointer("/drainTargetRunStream/id")
            .and_then(Value::as_str)
            != Some(newest_turn)
        || !wake_event(attempt, "turn/modelAttemptStarted")
        || !wake_event(completed, "turn/completed")
        || !view_terminal(completed, session_id, Some(newest_turn)).is_ok_and(|terminal| {
            terminal.is_some_and(|terminal| terminal.terminal == NativeTurnTerminal::Cancelled)
        })
    {
        return false;
    }

    // The final revisions of items from the retained turn can arrive after
    // its terminal. Require that anchor directly before the wake and revisions.
    let Some(anchor) = prefix.iter().rev().find(|event| {
        !(matches!(event.method.as_str(), "item/updated" | "item/completed")
            && owned_session(event)
            && event.params.pointer("/item/turnId").and_then(Value::as_str) == Some(retained_turn))
    }) else {
        return false;
    };
    anchor.method == "turn/completed"
        && view_terminal(anchor, session_id, Some(retained_turn))
            .is_ok_and(|terminal| terminal.is_some())
}

pub(super) async fn read_owned_turn(
    client: &NativeClient,
    session_id: &str,
    turn_id: &str,
    command_id: Option<String>,
    active_turn_id: Option<&str>,
    secrets: &[String],
) -> Result<Option<TurnFacts>> {
    if active_turn_id == Some(turn_id) {
        return Ok(Some(TurnFacts {
            command_id,
            turn_id: turn_id.to_owned(),
            status: Some("inProgress".to_owned()),
            final_text: None,
            native_error: None,
            terminal: false,
        }));
    }
    read_owned_turn_history(client, session_id, turn_id, command_id, secrets, true).await
}

pub(crate) async fn prove_owned_terminal_turn(
    client: &NativeClient,
    session_id: &str,
    turn_id: &str,
    secrets: &[String],
) -> Result<bool> {
    Ok(
        read_owned_turn_history(client, session_id, turn_id, None, secrets, false)
            .await?
            .is_some(),
    )
}

async fn read_owned_turn_history(
    client: &NativeClient,
    session_id: &str,
    turn_id: &str,
    command_id: Option<String>,
    secrets: &[String],
    needs_final_text: bool,
) -> Result<Option<TurnFacts>> {
    // Late item admission needs only the exact terminal receipt. Snapshot
    // readback also looks for final text, including on earlier view pages.
    let policy = SecretPolicy::new(secrets.iter().cloned());
    let mut cursor: Option<String> = None;
    let mut seen_cursors = HashSet::new();
    let mut terminal: Option<String> = None;
    let mut final_text: Option<String> = None;
    let mut native_error: Option<String> = None;
    'pages: for _ in 0..MAX_VIEW_PAGES {
        let response = read_backward_page(client, session_id, cursor.clone()).await?;
        for event in response.events.iter().rev() {
            if !needs_final_text && event.method != "turn/completed" {
                continue;
            }
            observe_view_event(
                event,
                session_id,
                turn_id,
                &policy,
                &mut terminal,
                &mut final_text,
                &mut native_error,
            )?;
            if terminal.is_some() && (!needs_final_text || final_text.is_some()) {
                break 'pages;
            }
        }
        match response.next_cursor {
            Some(next) if !next.is_empty() && seen_cursors.insert(next.clone()) => {
                cursor = Some(next);
            }
            Some(_) => {
                return Err(Error::new(
                    ErrorCode::NativeReadback,
                    "Muse view cursor repeated",
                ));
            }
            None => break,
        }
    }
    let Some(status) = terminal else {
        return Ok(None);
    };
    Ok(Some(TurnFacts {
        command_id,
        turn_id: turn_id.to_owned(),
        status: Some(status),
        final_text,
        native_error,
        terminal: true,
    }))
}

/// Fold one durable-sourced view record into the turn readback. Records for
/// other sessions or turns are skipped; a malformed record for the exact
/// requested turn fails the readback instead of guessing.
fn observe_view_event(
    event: &NativeUnframedViewEvent,
    session_id: &str,
    turn_id: &str,
    policy: &SecretPolicy,
    terminal: &mut Option<String>,
    final_text: &mut Option<String>,
    native_error: &mut Option<String>,
) -> Result<()> {
    match event.method.as_str() {
        "turn/completed" => {
            if let Some(completed) = view_terminal(event, session_id, Some(turn_id))?
                && terminal.is_none()
            {
                *terminal = Some(completed.terminal.projection().0.to_owned());
                // Keep the same bounded and redacted native error as live.
                if native_error.is_none() {
                    *native_error = turn_native_error(&completed, policy);
                }
            }
        }
        "item/completed" => {
            let completed: NativeItemCompletedNotification =
                serde_json::from_value(event.params.clone()).map_err(|_| {
                    Error::new(
                        ErrorCode::NativeReadback,
                        "Muse view item/completed did not match the 1.4 schema",
                    )
                })?;
            if completed.session_id != session_id
                || completed.item.kind != "agentMessage"
                || completed.item.turn_id.as_deref() != Some(turn_id)
            {
                return Ok(());
            }
            if final_text.is_none()
                && let Some(text) = completed.item.text.as_deref()
                && text.len() <= eliot_plugin::MAX_EVENT_BYTES
            {
                *final_text = Some(policy.redact_text(text));
            }
        }
        _ => {}
    }
    Ok(())
}

// Unix fixture: the existing NDJSON client talks to an inert local process,
// not to Muse or an account.
#[cfg(all(test, unix))]
mod deadline_readback_tests {
    use super::*;

    #[tokio::test]
    async fn start_readback_ignores_an_expired_or_late_reply_and_correlates_next_read() {
        let script = r#"
while IFS= read -r line; do
  case "$line" in *'"method":"view/page"'*) ;; *) exit 22;; esac
  case "$line" in
    *'"sessionId":"expired"'*) exit 23;;
    *'"sessionId":"late"'*) /bin/sleep 0.3; session=late; turn=too-late;;
    *'"sessionId":"next"'*) session=next; turn=accepted;;
    *) exit 24;;
  esac
  id=${line#*'"id":"'}
  id=${id%%'"'*}
  printf '{"jsonrpc":"2.0","id":"%s","result":{"events":[{"method":"turn/started","params":{"sessionId":"wrong","commandId":"command","turnId":"wrong","viewCursor":"1"}},{"method":"turn/started","params":{"sessionId":"%s","commandId":"wrong","turnId":"wrong-command","viewCursor":"2"}},{"method":"turn/started","params":{"sessionId":"%s","commandId":"command","turnId":"%s","viewCursor":"3"}}]}}\n' "$id" "$session" "$session" "$turn"
done
"#;
        let launch = NativeLaunch {
            program: OsString::from("/bin/sh"),
            args: vec![OsString::from("-c"), OsString::from(script)],
            cwd: std::env::temp_dir(),
            environment: vec![],
        };
        let mut process = NativeProcess::spawn(launch, SecretPolicy::new([] as [&str; 0]))
            .await
            .unwrap();
        let client = process.client();
        assert_eq!(
            read_start_by_command(&client, "expired", "command", Instant::now()).await,
            None
        );
        assert_eq!(
            read_start_by_command(
                &client,
                "late",
                "command",
                Instant::now() + std::time::Duration::from_millis(100)
            )
            .await,
            None
        );
        assert_eq!(
            read_start_by_command(
                &client,
                "next",
                "command",
                Instant::now() + std::time::Duration::from_secs(3)
            )
            .await
            .as_deref(),
            Some("accepted")
        );
        assert!(
            process
                .terminate(false, Instant::now() + std::time::Duration::from_secs(3))
                .await
                .unwrap()
                .success()
        );
    }
}
