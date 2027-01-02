use super::*;
use eliot_core::api::{
    EventsBoundsRequest, EventsBoundsResponse, EventsFilter, EventsReadRequest, EventsReadResponse,
    EventsSubscribeRequest, EventsSubscribeResponse,
};

const EVENT_SCAN_MAX: usize = 1_000;
const EVENT_RESPONSE_MAX_BYTES: usize = 900 * 1024;
const EVENT_RESPONSE_WRAPPER_RESERVE_BYTES: usize = 4 * 1024;
pub(super) const EVENT_RESPONSE_ENTRIES_MAX_BYTES: usize =
    EVENT_RESPONSE_MAX_BYTES - EVENT_RESPONSE_WRAPPER_RESERVE_BYTES;
const LIVE_WAIT_MAX_MS: u64 = 30_000;

#[derive(Clone)]
struct EventFilter {
    agents: HashSet<String>,
    kinds: HashSet<String>,
    sources: HashSet<String>,
    /// Encoded variable scopes whose Agent-less `var.changed` facts ride
    /// along with an Agent filter: the scopes that Agent can read.
    var_scopes: HashSet<String>,
}

impl Router {
    /// Variable scopes an Agent can read (global plus its own project), so
    /// its event filter sees those Agent-less `var.changed` facts. Other
    /// principals keep the plain filter: the owner reads every event
    /// unfiltered.
    async fn readable_var_scopes(&self, principal: &Principal) -> Result<HashSet<String>> {
        let Principal::Agent { id, .. } = principal else {
            return Ok(HashSet::new());
        };
        let id = id.clone();
        self.read_snapshot(move |store| {
            let mut scopes = HashSet::from([eliot_core::api::VarScope::Global.encoded()]);
            if let Some(agent) = store.get_agent(&id)? {
                scopes.insert(
                    eliot_core::api::VarScope::Project(agent.project_scope().to_owned()).encoded(),
                );
            }
            Ok(scopes)
        })
        .await
    }

    pub(super) async fn events_bounds(
        &self,
        params: RpcParams<'_, eliot_core::api::EventsBoundsRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::EventsBoundsResponse>> {
        let request: EventsBoundsRequest = params.decode()?;
        request.validate()?;
        let mut filter = authorize_event_filter(request.filter, principal)?;
        filter.var_scopes = self.readable_var_scopes(principal).await?;
        let bounds = self
            .read_snapshot(move |store| {
                Ok(EventsBoundsResponse {
                    pruned_through: filter.replay_floor(store)?,
                    hi: store.high_water()?,
                })
            })
            .await?;
        bounds.validate()?;
        RpcReply::encode_internal(bounds, "event bounds could not be encoded")
    }

    pub(super) async fn events_read(
        &self,
        params: RpcParams<'_, eliot_core::api::EventsReadRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::EventsReadResponse>> {
        let request: EventsReadRequest = params.decode()?;
        request.validate()?;
        let mut filter = authorize_event_filter(request.filter, principal)?;
        filter.var_scopes = self.readable_var_scopes(principal).await?;
        let (events, next, high_water, truncated, _) = self
            .read_filtered(
                request.after,
                request.limit,
                None,
                EVENT_RESPONSE_ENTRIES_MAX_BYTES,
                &filter,
            )
            .await?;
        RpcReply::encode_internal(
            EventsReadResponse {
                events,
                next,
                high_water,
                truncated,
            },
            "events.read response could not be encoded",
        )
    }

    pub(super) async fn events_subscribe(
        &self,
        params: RpcParams<'_, eliot_core::api::EventsSubscribeRequest>,
        principal: &Principal,
    ) -> Result<RpcReply<eliot_core::api::EventsSubscribeResponse>> {
        let request: EventsSubscribeRequest = params.decode()?;
        request.validate()?;
        let limit = request.limit;
        let wait_ms = request.wait_ms.min(LIVE_WAIT_MAX_MS);
        let mut filter = authorize_event_filter(request.filter, principal)?;
        filter.var_scopes = self.readable_var_scopes(principal).await?;

        // Subscribe before reading high-water so commits are either replayed or buffered.
        let mut receiver = self.inner.bus.subscribe();
        let (mut events, mut cursor, mut high_water, mut truncated, mut encoded_bytes) = self
            .read_filtered(
                request.after,
                limit,
                None,
                EVENT_RESPONSE_ENTRIES_MAX_BYTES,
                &filter,
            )
            .await?;
        let mut lagged = false;

        if wait_ms > 0 && events.len() < limit && !truncated {
            let deadline = Instant::now() + Duration::from_millis(wait_ms);
            while events.len() < limit && !truncated {
                match timeout_at(deadline, receiver.recv()).await {
                    Ok(Ok(event)) => {
                        if event.seq <= cursor {
                            continue;
                        }
                        let remaining = limit - events.len();
                        let remaining_bytes =
                            EVENT_RESPONSE_ENTRIES_MAX_BYTES.saturating_sub(encoded_bytes);
                        let replay = self
                            .read_filtered(
                                cursor,
                                remaining,
                                Some(event.seq),
                                remaining_bytes,
                                &filter,
                            )
                            .await?;
                        events.extend(replay.0);
                        cursor = replay.1;
                        high_water = high_water.max(event.seq).max(replay.2);
                        encoded_bytes = encoded_bytes.saturating_add(replay.4);
                        truncated |= replay.3;
                    }
                    Ok(Err(broadcast::error::RecvError::Lagged(_))) => {
                        lagged = true;
                        let remaining = limit - events.len();
                        let remaining_bytes =
                            EVENT_RESPONSE_ENTRIES_MAX_BYTES.saturating_sub(encoded_bytes);
                        let replay = self
                            .read_filtered(cursor, remaining, None, remaining_bytes, &filter)
                            .await?;
                        events.extend(replay.0);
                        cursor = replay.1;
                        high_water = high_water.max(replay.2);
                        truncated |= replay.3;
                        break;
                    }
                    Ok(Err(broadcast::error::RecvError::Closed)) => {
                        return Err(Error::new(ErrorCode::Unavailable, "event bus is closed"));
                    }
                    Err(_) => break,
                }
            }
        }
        RpcReply::encode_internal(
            EventsSubscribeResponse {
                events,
                next: cursor,
                high_water,
                lagged,
                truncated,
            },
            "events.subscribe response could not be encoded",
        )
    }

    async fn read_filtered(
        &self,
        after: i64,
        limit: usize,
        through: Option<i64>,
        byte_budget: usize,
        filter: &EventFilter,
    ) -> Result<(Vec<Event>, i64, i64, bool, usize)> {
        if after < 0 || limit == 0 || limit > PAGE_MAX {
            return Err(Error::new(ErrorCode::Invalid, "invalid event query bounds"));
        }
        let byte_budget = byte_budget.min(EVENT_RESPONSE_ENTRIES_MAX_BYTES);
        let filter = filter.clone();
        self.read_snapshot(move |store| {
            let high_water = match through {
                Some(bound) => bound,
                None => store.high_water()?,
            };
            if high_water < after {
                return Err(Error::new(
                    ErrorCode::Invalid,
                    "event cursor is above the high-water mark",
                ));
            }
            filter.require_replay_cursor(store, after)?;
            let mut cursor = after;
            let mut scanned = 0;
            let mut events = Vec::new();
            let mut encoded_bytes = 0_usize;
            let mut byte_limited = false;
            if !filter.agents.is_empty() {
                // Named Agents read through the `(agent, seq)` index, so the
                // per-call bound counts matched rows and other Agents' traffic
                // costs nothing. A noncanonical id matches no row.
                let agents: Vec<i64> = filter
                    .agents
                    .iter()
                    .filter_map(|agent| eliot_core::parse_agent_id(agent).ok())
                    .collect();
                let kinds: Vec<&str> = filter.kinds.iter().map(String::as_str).collect();
                let sources: Vec<&str> = filter.sources.iter().map(String::as_str).collect();
                let var_scopes: Vec<&str> = filter.var_scopes.iter().map(String::as_str).collect();
                while cursor < high_water && events.len() < limit {
                    let page = store.read_agent_events(
                        &agents,
                        &kinds,
                        &sources,
                        &var_scopes,
                        cursor,
                        high_water,
                        limit - events.len(),
                    )?;
                    if page.is_empty() {
                        cursor = high_water;
                        break;
                    }
                    for event in page {
                        let cost = encoded_event_cost(&event)?;
                        if encoded_bytes.saturating_add(cost) > byte_budget {
                            byte_limited = true;
                            break;
                        }
                        encoded_bytes += cost;
                        cursor = event.seq;
                        events.push(event);
                    }
                    if byte_limited {
                        break;
                    }
                }
            }
            while filter.agents.is_empty()
                && cursor < high_water
                && events.len() < limit
                && scanned < EVENT_SCAN_MAX
            {
                let page_limit = (EVENT_SCAN_MAX - scanned).clamp(1, 256);
                let page = store.read_retained_events(cursor, page_limit, Some(high_water))?;
                if page.is_empty() {
                    cursor = high_water;
                    break;
                }
                for event in &page {
                    scanned += 1;
                    if filter.matches(event) {
                        let cost = encoded_event_cost(event)?;
                        if encoded_bytes.saturating_add(cost) > byte_budget {
                            byte_limited = true;
                            break;
                        }
                        encoded_bytes += cost;
                        events.push(event.clone());
                    }
                    cursor = event.seq;
                    if events.len() == limit {
                        break;
                    }
                }
                if byte_limited || events.len() == limit {
                    break;
                }
            }
            Ok((
                events,
                cursor,
                high_water,
                cursor < high_water,
                encoded_bytes,
            ))
        })
        .await
    }
}

impl EventFilter {
    fn replay_floor(&self, store: &eliot_store::Store) -> Result<i64> {
        let agents: Vec<i64> = self
            .agents
            .iter()
            .filter_map(|agent| eliot_core::parse_agent_id(agent).ok())
            .collect();
        let kinds: Vec<&str> = self.kinds.iter().map(String::as_str).collect();
        let sources: Vec<&str> = self.sources.iter().map(String::as_str).collect();
        let var_scopes: Vec<&str> = self.var_scopes.iter().map(String::as_str).collect();
        store.event_replay_floor(
            (!self.agents.is_empty()).then_some(agents.as_slice()),
            &kinds,
            &sources,
            &var_scopes,
        )
    }

    fn require_replay_cursor(&self, store: &eliot_store::Store, after: i64) -> Result<()> {
        let floor = self.replay_floor(store)?;
        if after < floor {
            return Err(Error::new(
                ErrorCode::HistoryGap,
                format!(
                    "requested event history is no longer fully retained. Earliest resume cursor is {floor}."
                ),
            ));
        }
        Ok(())
    }

    fn matches(&self, event: &Event) -> bool {
        (self.agents.is_empty()
            || event
                .agent
                .as_ref()
                .is_some_and(|agent| self.agents.contains(agent))
            || (event.agent.is_none()
                && event.kind == "var.changed"
                && event.data["scope"]
                    .as_str()
                    .is_some_and(|s| self.var_scopes.contains(s))))
            && (self.kinds.is_empty() || self.kinds.contains(&event.kind))
            && (self.sources.is_empty() || self.sources.contains(&event.source))
    }
}

fn encoded_event_cost(event: &Event) -> Result<usize> {
    let encoded = serde_json::to_vec(event).map_err(|error| {
        Error::new(
            ErrorCode::Internal,
            format!("encode event page entry: {error}"),
        )
    })?;
    Ok(encoded.len().saturating_add(1))
}

fn authorize_event_filter(raw: EventsFilter, principal: &Principal) -> Result<EventFilter> {
    raw.validate()?;
    let mut filter = EventFilter {
        agents: raw.agents.into_iter().collect(),
        kinds: raw.kinds.into_iter().collect(),
        sources: raw.sources.into_iter().collect(),
        var_scopes: HashSet::new(),
    };
    if let Principal::Agent { id, .. } = principal
        && !filter.agents.is_empty()
        && !filter.agents.contains(id)
    {
        return Err(Error::new(
            ErrorCode::NotAllowed,
            "event filter is outside the caller's scope",
        ));
    }
    if let Principal::Agent { id, .. } = principal {
        filter.agents.clear();
        filter.agents.insert(id.clone());
    }
    Ok(filter)
}
