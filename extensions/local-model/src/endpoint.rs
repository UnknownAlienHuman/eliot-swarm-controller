use reqwest::{Client, Method, StatusCode, Url, redirect::Policy};
use serde_json::{Value, json};
use std::{
    error::Error,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};
use tokio::{net::TcpStream, time::Instant};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const HEALTH_LIMIT: usize = 64 * 1024;
const RESPONSE_LIMIT: usize = 256 * 1024;
const HEALTH_TIMEOUT: Duration = Duration::from_secs(3);
const STATUS_TIMEOUT: Duration = Duration::from_secs(10);
const CHECK_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Debug, Eq, PartialEq)]
pub enum Health {
    Unreachable,
    Unknown,
    Loading,
    Unloaded,
    Loaded(Option<String>),
    OtherResponder,
}

impl Health {
    pub fn allows_local_check(&self, alias: &str) -> bool {
        match self {
            Self::Loaded(Some(model)) => model == alias,
            Self::Loading | Self::Unloaded | Self::Loaded(None) => true,
            _ => false,
        }
    }
}

pub struct Endpoint {
    base: Url,
    client: Client,
    addresses: Vec<SocketAddr>,
}

#[derive(Debug)]
pub struct Check {
    pub reply: String,
    pub decode_tokens_per_second: Option<Value>,
}

fn fault(detail: &str) -> Box<dyn Error + Send + Sync> {
    io::Error::other(detail.to_owned()).into()
}

fn local_address(host: &str, port: u16) -> Result<SocketAddr> {
    if port == 0 {
        return Err(fault("configure a nonzero server port"));
    }
    let ip = match host {
        "localhost" | "0.0.0.0" => IpAddr::V4(Ipv4Addr::LOCALHOST),
        "::" | "[::]" => IpAddr::V6(Ipv6Addr::LOCALHOST),
        host => host
            .strip_prefix('[')
            .and_then(|s| s.strip_suffix(']'))
            .unwrap_or(host)
            .parse::<IpAddr>()
            .map_err(|_| fault("configure a local IP address or localhost"))?,
    };
    if !ip.is_loopback() {
        return Err(fault(
            "this extension only connects to a loopback model endpoint",
        ));
    }
    Ok(SocketAddr::new(ip, port))
}

fn classify(code: StatusCode, body: &Value) -> Health {
    let status = body["status"].as_str();
    let model = body["model"].as_str().map(str::to_owned);
    if !(code.is_success() || code == StatusCode::SERVICE_UNAVAILABLE) {
        return Health::OtherResponder;
    }
    if body["loading"].as_bool() == Some(true) || status == Some("loading") {
        Health::Loading
    } else if code.is_success() && status == Some("ok") && body["loaded"].as_bool() == Some(true) {
        Health::Loaded(model)
    } else if status == Some("unloaded")
        || status == Some("ok") && body["loaded"].as_bool() == Some(false)
    {
        Health::Unloaded
    } else {
        Health::OtherResponder
    }
}

impl Endpoint {
    pub fn new(host: &str, port: u16) -> Result<Self> {
        let local = local_address(host, port)?;
        let mut client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .connect_timeout(HEALTH_TIMEOUT);
        let mut addresses = vec![local];
        let address = if host == "localhost" {
            addresses.push(SocketAddr::new(Ipv6Addr::LOCALHOST.into(), port));
            client = client.resolve_to_addrs("localhost", &addresses);
            format!("localhost:{port}")
        } else {
            local.to_string()
        };
        let base = Url::parse(&format!("http://{address}/"))?;
        let client = client.build()?;
        Ok(Self {
            base,
            client,
            addresses,
        })
    }

    pub fn base(&self) -> &Url {
        &self.base
    }

    async fn request(
        &self,
        method: Method,
        path: &str,
        budget: Duration,
        limit: usize,
        input: Option<(&Value, &str)>,
    ) -> Result<(StatusCode, Value)> {
        let url = self.base.join(path)?;
        let mut request = self.client.request(method, url).timeout(budget);
        if let Some((body, session)) = input {
            request = request
                .header("Content-Type", "application/json")
                .header("X-Session-Id", session)
                .body(serde_json::to_vec(body)?);
        }
        let mut response = request.send().await?;
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|size| size > limit as u64)
        {
            return Err(fault("local endpoint response exceeds its bound"));
        }
        let mut body = Vec::new();
        while let Some(chunk) = response.chunk().await? {
            if chunk.len() > limit.saturating_sub(body.len()) {
                return Err(fault("local endpoint response exceeds its bound"));
            }
            body.extend_from_slice(&chunk);
        }
        // An unexpected HTML response is still a reachable HTTP listener.
        let value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        Ok((status, value))
    }

    pub async fn health(&self) -> Health {
        match self
            .request(Method::GET, "health", HEALTH_TIMEOUT, HEALTH_LIMIT, None)
            .await
        {
            Ok((code, body)) => classify(code, &body),
            Err(error)
                if error
                    .downcast_ref::<reqwest::Error>()
                    .is_some_and(|e| e.is_connect() && !e.is_timeout()) =>
            {
                // A connector's last error is not evidence about every
                // address it tried, notably with dual-stack localhost.
                let deadline = Instant::now() + HEALTH_TIMEOUT;
                for address in &self.addresses {
                    match tokio::time::timeout_at(deadline, TcpStream::connect(address)).await {
                        Ok(Err(error)) if error.kind() == io::ErrorKind::ConnectionRefused => {}
                        _ => return Health::Unknown,
                    }
                }
                Health::Unreachable
            }
            Err(_) => Health::Unknown,
        }
    }

    pub async fn status(&self) -> Result<Value> {
        let (code, body) = self
            .request(
                Method::GET,
                "v1/status",
                STATUS_TIMEOUT,
                RESPONSE_LIMIT,
                None,
            )
            .await?;
        if code.is_success() && body.is_object() {
            Ok(body)
        } else {
            Err(fault("local endpoint did not provide a status object"))
        }
    }

    async fn completion(
        &self,
        alias: &str,
        messages: &[Value],
        session: &str,
        deadline: Instant,
    ) -> Result<Value> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(fault("local check deadline expired"));
        }
        let (code, result) = self
            .request(
                Method::POST,
                "v1/chat/completions",
                remaining,
                RESPONSE_LIMIT,
                Some((
                    &json!({
                        "model": alias, "messages": messages,
                        "reasoning_effort": "low", "max_tokens": 2048,
                        "tools": [{"type":"function","function":{
                            "name":"read_file","description":"Return the supplied fixture",
                            "parameters":{"type":"object","properties":{"path":{"type":"string"}},
                                          "required":["path"]}
                        }}]
                    }),
                    session,
                )),
            )
            .await?;
        if !code.is_success() {
            return Err(fault(&format!(
                "local completion returned HTTP {}",
                code.as_u16()
            )));
        }
        Ok(result)
    }

    /// Explicitly qualify a direct local two-round tool call; never access a
    /// path requested by the model. A live unloaded server may warm up here.
    pub async fn check(&self, alias: &str) -> Result<Check> {
        if alias.trim().is_empty() || alias.len() > 256 {
            return Err(fault("configure a nonempty model alias"));
        }
        let deadline = Instant::now() + CHECK_TIMEOUT;
        let health = self.health().await;
        if !health.allows_local_check(alias) {
            return Err(fault(&format!(
                "local health did not confirm an eligible endpoint: {health:?}"
            )));
        }
        let session = format!("swarm-local-check-{}", ulid::Ulid::generate());
        let mut messages = vec![json!({
            "role":"user",
            "content":"Call read_file with path config/ports.txt, then reply with only its API port number."
        })];
        let first = self
            .completion(alias, &messages, &session, deadline)
            .await?;
        let mut assistant = message(&first)?.clone();
        let calls = assistant["tool_calls"]
            .as_array()
            .filter(|calls| calls.len() == 1)
            .ok_or_else(|| fault("expected exactly one fixture tool call"))?;
        let call = &calls[0];
        let id = call["id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 256)
            .ok_or_else(|| fault("fixture tool call has no bounded ID"))?
            .to_owned();
        let arguments: Value =
            serde_json::from_str(call["function"]["arguments"].as_str().unwrap_or_default())?;
        if call["function"]["name"] != "read_file" || arguments["path"] != "config/ports.txt" {
            return Err(fault("model did not request the exact synthetic fixture"));
        }
        assistant["role"] = json!("assistant");
        messages.push(assistant);
        messages.push(json!({"role":"tool","tool_call_id":id,"content":"api=7443\nadmin=9100\n"}));
        let second = self
            .completion(alias, &messages, &session, deadline)
            .await?;
        let answer = message(&second)?["content"].as_str().unwrap_or_default();
        if answer.trim() != "7443" {
            return Err(fault("tool fixture reply was not the exact API port"));
        }
        Ok(Check {
            reply: answer.trim().to_owned(),
            decode_tokens_per_second: second.pointer("/timings/predicted_per_second").cloned(),
        })
    }
}

fn message(response: &Value) -> Result<&Value> {
    response
        .pointer("/choices/0/message")
        .filter(|message| message.is_object())
        .ok_or_else(|| fault("local completion has no assistant message"))
}
