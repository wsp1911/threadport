//! Feishu persistent connection. The endpoint and signed URL never leave this module.
use super::{
    app::{App, Error, response},
    normalize,
};
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use serde_json::{Value, json};
use std::{collections::HashMap, future::Future, time::Duration};
use threadport::{Event, Inbound};
use tokio::time::{Instant, timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};

#[derive(Clone, Debug)]
pub enum State {
    Connecting,
    Connected,
    Retrying { error: Error, delay: Duration },
}

#[derive(Clone, PartialEq, prost::Message)]
struct Header {
    #[prost(string, required, tag = "1")]
    key: String,
    #[prost(string, required, tag = "2")]
    value: String,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Frame {
    #[prost(uint64, required, tag = "1")]
    seq_id: u64,
    #[prost(uint64, required, tag = "2")]
    log_id: u64,
    #[prost(int32, required, tag = "3")]
    service: i32,
    #[prost(int32, required, tag = "4")]
    method: i32,
    #[prost(message, repeated, tag = "5")]
    headers: Vec<Header>,
    #[prost(string, optional, tag = "6")]
    encoding: Option<String>,
    #[prost(string, optional, tag = "7")]
    payload_type: Option<String>,
    #[prost(bytes, optional, tag = "8")]
    payload: Option<Vec<u8>>,
    #[prost(string, optional, tag = "9")]
    log_id_new: Option<String>,
}
impl Frame {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|h| h.key == name)
            .map(|h| h.value.as_str())
    }
    fn encode_message(&self) -> Message {
        Message::Binary(self.encode_to_vec().into())
    }
    fn ping(service: i32) -> Self {
        Self {
            service,
            headers: vec![Header {
                key: "type".into(),
                value: "ping".into(),
            }],
            ..Default::default()
        }
    }
}

struct Parts {
    since: Instant,
    chunks: Vec<Option<Vec<u8>>>,
    bytes: usize,
}
const INVALID: Error = Error::Invalid("WebSocket frame");
const LOST: Error = Error::Network("WebSocket");
const MAX_EVENT: usize = 2 * 1024 * 1024;
fn assemble(
    frame: &mut Frame,
    pending: &mut HashMap<String, Parts>,
) -> Result<Option<Vec<u8>>, Error> {
    let payload = frame.payload.take().ok_or(INVALID)?;
    if payload.len() > MAX_EVENT {
        return Err(INVALID);
    }
    let count: usize = frame
        .header("sum")
        .unwrap_or("1")
        .parse()
        .map_err(|_| INVALID)?;
    let seq: usize = frame
        .header("seq")
        .unwrap_or("0")
        .parse()
        .map_err(|_| INVALID)?;
    if count > 128 || seq >= count {
        return Err(INVALID);
    }
    if count == 1 {
        return Ok(Some(payload));
    }
    let id = frame
        .header("message_id")
        .filter(|v| !v.is_empty())
        .ok_or(INVALID)?;
    pending.retain(|_, p| p.since.elapsed() < Duration::from_secs(30));
    if pending.len() >= 16 && !pending.contains_key(id) {
        return Err(INVALID);
    }
    let parts = pending.entry(id.into()).or_insert_with(|| Parts {
        since: Instant::now(),
        chunks: vec![None; count],
        bytes: 0,
    });
    if count != parts.chunks.len() {
        return Err(INVALID);
    }
    if let Some(existing) = &parts.chunks[seq] {
        if *existing != payload {
            return Err(INVALID);
        }
    } else {
        parts.bytes += payload.len();
        if parts.bytes > MAX_EVENT {
            return Err(INVALID);
        }
        parts.chunks[seq] = Some(payload);
    }
    if parts.chunks.iter().any(Option::is_none) {
        return Ok(None);
    }
    Ok(Some(
        pending
            .remove(id)
            .ok_or(INVALID)?
            .chunks
            .into_iter()
            .flatten()
            .flatten()
            .collect(),
    ))
}

impl App {
    /// Run until dropped. Return true only after durable acceptance or denial.
    /// False requests provider retry. Reconnects obtain fresh signed URLs.
    pub async fn listen<F, Fut, S>(&self, tenant: &str, bot: &str, mut deliver: F, mut state: S)
    where
        F: FnMut(Event) -> Fut,
        Fut: Future<Output = bool>,
        S: FnMut(State),
    {
        let mut delay = Duration::from_secs(2);
        loop {
            state(State::Connecting);
            let mut connected = false;
            let err = self
                .session(tenant, bot, &mut deliver, || {
                    connected = true;
                    state(State::Connected)
                })
                .await;
            if connected {
                delay = Duration::from_secs(2);
            }
            let error = err.err().unwrap_or(LOST);
            state(State::Retrying { error, delay });
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(Duration::from_secs(120));
        }
    }
    async fn session<F, Fut>(
        &self,
        tenant: &str,
        bot: &str,
        deliver: &mut F,
        connected: impl FnOnce(),
    ) -> Result<(), Error>
    where
        F: FnMut(Event) -> Fut,
        Fut: Future<Output = bool>,
    {
        if tenant.trim().is_empty() || self.directory().await?.bot.open_id != bot {
            return Err(Error::Identity);
        }
        let s = &self.sender;
        let v = response(
            s.client
                .post(format!("{}/callback/ws/endpoint", self.origin))
                .header("locale", "en")
                .json(&json!({"AppID":s.app_id,"AppSecret":s.app_secret})),
            "WebSocket endpoint",
        )
        .await?;
        let url = v["data"]["URL"]
            .as_str()
            .and_then(|s| reqwest::Url::parse(s).ok())
            .ok_or(Error::Invalid("WebSocket endpoint"))?;
        if url.scheme() != "wss"
            && !(cfg!(test) && url.scheme() == "ws" && url.host_str() == Some("127.0.0.1"))
        {
            return Err(Error::Invalid("WebSocket endpoint"));
        }
        let service = url
            .query_pairs()
            .find(|(k, _)| k == "service_id")
            .and_then(|(_, v)| v.parse::<i32>().ok())
            .ok_or(Error::Invalid("service ID"))?;
        let (mut ws, _) = timeout(Duration::from_secs(15), connect_async(url.as_str()))
            .await
            .map_err(|_| LOST)?
            .map_err(|_| LOST)?;
        connected();
        let interval = |v: &Value| {
            Duration::from_secs(v["PingInterval"].as_u64().unwrap_or(120).clamp(1, 600))
        };
        let mut period = interval(&v["data"]["ClientConfig"]);
        let mut next = Instant::now() + period;
        let mut last = Instant::now();
        let mut pending = HashMap::new();
        loop {
            let msg = tokio::select! {
                _ = tokio::time::sleep_until(next) => {
                    if last.elapsed() >= period * 3 {
                        return Err(LOST);
                    }
                    timeout(Duration::from_secs(10), ws.send(Frame::ping(service).encode_message()))
                        .await.map_err(|_| LOST)?.map_err(|_| LOST)?;
                    next = Instant::now() + period;
                    continue;
                }
                m = ws.next() => m.ok_or(LOST)?.map_err(|_| LOST)?,
            };
            last = Instant::now();
            let bytes = match msg {
                Message::Close(_) => return Err(LOST),
                Message::Binary(bytes) => bytes,
                _ => continue,
            };
            let mut frame = Frame::decode(bytes).map_err(|_| INVALID)?;
            if frame.method == 0 {
                if frame.header("type") == Some("pong")
                    && let Some(data) = &frame.payload
                    && let Ok(config) = serde_json::from_slice::<Value>(data)
                    && config["PingInterval"].is_u64()
                {
                    period = interval(&config);
                    next = Instant::now() + period;
                }
                continue;
            }
            if frame.method != 1 || frame.header("type") != Some("event") {
                continue;
            }
            let Some(body) = assemble(&mut frame, &mut pending)? else {
                continue;
            };
            let start = Instant::now();
            let event: Value = serde_json::from_slice(&body).map_err(|_| INVALID)?;
            let accepted = match normalize(&event, &s.connection, &s.app_id, tenant, bot) {
                Ok(Inbound::Message(e)) => deliver(e).await,
                Ok(Inbound::Ignored) | Err(crate::Error::Unauthorized) => true,
                _ => false,
            };
            frame.headers.push(Header {
                key: "biz_rt".into(),
                value: start.elapsed().as_millis().to_string(),
            });
            frame.payload = Some(
                serde_json::to_vec(&json!({"code":if accepted {200} else {500}}))
                    .map_err(|_| INVALID)?,
            );
            timeout(Duration::from_secs(10), ws.send(frame.encode_message()))
                .await
                .map_err(|_| LOST)?
                .map_err(|_| LOST)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    fn part(body: &[u8], seq: usize, sum: usize) -> Frame {
        Frame {
            method: 1,
            service: 12,
            seq_id: 987,
            log_id: 567,
            log_id_new: Some("log".into()),
            headers: [
                ("type", "event".into()),
                ("sum", sum.to_string()),
                ("seq", seq.to_string()),
                ("message_id", "part-id".into()),
            ]
            .into_iter()
            .map(|(k, v)| Header {
                key: k.into(),
                value: v,
            })
            .collect(),
            payload: Some(body.to_vec()),
            ..Default::default()
        }
    }

    #[test]
    fn bounded_fragments_are_order_independent() {
        let mut cache = HashMap::new();
        assert!(assemble(&mut part(b"a", 0, 0), &mut cache).is_err());
        assert!(assemble(&mut part(b"a", 0, 129), &mut cache).is_err());
        assert!(assemble(&mut part(b"a", 2, 2), &mut cache).is_err());
        for _ in 0..2 {
            assert_eq!(assemble(&mut part(b"b", 1, 2), &mut cache).unwrap(), None);
        }
        assert!(assemble(&mut part(b"x", 1, 2), &mut cache).is_err());
        assert_eq!(
            assemble(&mut part(b"a", 0, 2), &mut cache)
                .unwrap()
                .unwrap(),
            b"ab"
        );
        assert!(cache.is_empty());
    }

    #[tokio::test]
    async fn directory_and_persistent_delivery() {
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/events?service_id=12", ws.local_addr().unwrap());
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut app = App::new("feishu".into(), "cli_test".into(), "secret".into()).unwrap();
        app.origin = format!("http://{}", http.local_addr().unwrap());
        Arc::get_mut(&mut app.sender).unwrap().base = app.origin.clone();
        type Params = axum::extract::Query<HashMap<String, String>>;
        let router = Router::new()
            .route(
                "/auth/v3/tenant_access_token/internal",
                post(|| async { Json(json!({"code":0,"tenant_access_token":"test"})) }),
            )
            .route(
                "/bot/v3/info",
                get(|| async {
                    Json(json!({"code":0,"bot":{"open_id":"ou_bot","app_name":"Helper"}}))
                }),
            )
            .route(
                "/im/v1/chats",
                get(|q: Params| async move {
                    let data = if q.get("page_token").is_none() {
                        json!({"items":[{"external":true}],"page_token":"next","has_more":true})
                    } else {
                        json!({"items":[{"chat_id":"oc_a","tenant_key":"t","name":"Team"}]})
                    };
                    Json(json!({"code":0, "data":data}))
                }),
            )
            .route(
                "/im/v1/chats/oc_a/members",
                get(|q: Params| async move {
                    assert_eq!(q["member_id_type"], "open_id");
                    let alice = json!({"member_id":"ou_a","tenant_key":"t","name":"Alice"});
                    Json(json!({"code":0,"data":{"items":[alice]}}))
                }),
            )
            .route(
                "/im/v1/chats/oc_empty/members",
                get(|| async { Json(json!({"code":0,"data":{"items":null,"has_more":false}})) }),
            )
            .route(
                "/callback/ws/endpoint",
                post(move |Json(body): Json<Value>| async move {
                    assert_eq!(body, json!({"AppID":"cli_test","AppSecret":"secret"}));
                    let data = json!({"URL":url,"ClientConfig":{"PingInterval":1}});
                    Json(json!({"code":0,"data":data}))
                }),
            );
        let api = tokio::spawn(async move { axum::serve(http, router).await.unwrap() });
        let dir = app.directory().await.unwrap();
        assert_eq!(dir.bot.name, "Helper");
        assert_eq!(dir.groups().await.unwrap()[0].id, "oc_a");
        assert_eq!(dir.members("oc_a").await.unwrap()[0].name, "Alice");
        assert!(dir.members("oc_empty").await.unwrap().is_empty());
        assert!(dir.members("oc_/../").await.is_err());
        let got = Arc::new(Mutex::new(Vec::new()));
        let received = got.clone();
        let job = tokio::spawn(async move {
            app.listen(
                "t",
                "ou_bot",
                move |e| {
                    let mut events = received.lock().unwrap();
                    events.push(e);
                    std::future::ready(events.len() > 1)
                },
                |_| {},
            )
            .await
        });
        timeout(Duration::from_secs(8), async {
            let mut peer = accept_async(ws.accept().await.unwrap().0).await.unwrap();
            let ping = Frame::decode(peer.next().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(ping.header("type"), Some("ping"));
            assert_eq!(ping.service, 12);
            for (tenant, code) in [("other", 200), ("t", 500), ("t", 200)] {
                let body = serde_json::to_vec(&json!({
                    "schema":"2.0",
                    "header":{
                        "app_id":"cli_test", "tenant_key":tenant,
                        "event_type":"im.message.receive_v1"
                    },
                    "event":{
                        "sender":{"sender_type":"user","sender_id":{"open_id":"ou_a"}},
                        "message":{
                            "message_id":"om_1", "chat_id":"oc_a", "message_type":"text",
                            "content":json!({"text":"hello"}).to_string(),
                            "mentions":[{"id":{"open_id":"ou_bot"}}]
                        }
                    }
                }))
                .unwrap();
                peer.send(part(&body[10..], 1, 2).encode_message())
                    .await
                    .unwrap();
                peer.send(part(&body[..10], 0, 2).encode_message())
                    .await
                    .unwrap();
                let ack = Frame::decode(peer.next().await.unwrap().unwrap().into_data()).unwrap();
                assert_eq!(ack.seq_id, 987);
                assert_eq!(ack.log_id_new.as_deref(), Some("log"));
                let payload: Value = serde_json::from_slice(&ack.payload.unwrap()).unwrap();
                assert_eq!(payload["code"], code);
            }
            peer.close(None).await.unwrap();
            let mut peer = accept_async(ws.accept().await.unwrap().0).await.unwrap();
            let ping = Frame::decode(peer.next().await.unwrap().unwrap().into_data()).unwrap();
            assert_eq!(ping.header("type"), Some("ping"));
        })
        .await
        .unwrap();
        let events = got.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert!(events[0].addressed);
        assert_eq!(events[0].path, ["oc_a", "om_1"]);
        assert_eq!(events[0], events[1]);
        job.abort();
        api.abort();
    }
}
