//! A small reference host. The application owns session and task semantics.
use axum::{
    Json, Router,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use serde_json::json;
use std::{
    env,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use threadport::{Binding, Inbound, Outcome, Sender, Source};
use threadport_sqlite::{Store, Work};
use threadport_webhooks::{feishu, github};

type Error = Box<dyn std::error::Error + Send + Sync>;
type Result<T> = std::result::Result<T, Error>;
#[derive(Clone)]
struct Queue(Arc<Mutex<Store>>);
impl Queue {
    async fn run<R: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Store) -> threadport_sqlite::Result<R> + Send + 'static,
    ) -> Result<R> {
        let db = self.0.clone();
        tokio::task::spawn_blocking(move || {
            let mut guard = db.lock().map_err(|_| "queue lock poisoned")?;
            Ok(f(&mut guard)?)
        })
        .await?
    }
}
fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}
fn header<'a>(h: &'a HeaderMap, name: &str) -> &'a str {
    h.get(name)
        .and_then(|s| s.to_str().ok())
        .unwrap_or_default()
}
async fn accept(
    db: &Queue,
    result: std::result::Result<Inbound, threadport_webhooks::Error>,
) -> Response {
    match result {
        Ok(Inbound::Challenge(c)) => Json(json!({"challenge":c})).into_response(),
        Ok(Inbound::Message(e)) => match db.run(move |s| s.ingest(&e)).await {
            Ok(_) => StatusCode::OK.into_response(),
            Err(_) => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        },
        Ok(Inbound::Ignored) => StatusCode::OK.into_response(),
        Err(threadport_webhooks::Error::Unauthorized) => StatusCode::UNAUTHORIZED.into_response(),
        Err(_) => StatusCode::BAD_REQUEST.into_response(),
    }
}
async fn github_hook(
    State((db, source)): State<(Queue, Arc<github::Github>)>,
    h: HeaderMap,
    b: Bytes,
) -> Response {
    accept(
        &db,
        source.receive(github::Request {
            body: &b,
            signature: header(&h, "x-hub-signature-256"),
            event: header(&h, "x-github-event"),
        }),
    )
    .await
}
async fn feishu_hook(
    State((db, source)): State<(Queue, Arc<feishu::Feishu>)>,
    h: HeaderMap,
    b: Bytes,
) -> Response {
    accept(
        &db,
        source.receive(feishu::Request {
            body: &b,
            signature: header(&h, "x-lark-signature"),
            nonce: header(&h, "x-lark-request-nonce"),
            timestamp: header(&h, "x-lark-request-timestamp"),
            now: now(),
        }),
    )
    .await
}

fn delay(attempt: u32) -> i64 {
    1_i64 << attempt.min(8)
}
async fn outbound(db: Queue, id: &'static str, sender: impl Sender) -> Result<()> {
    loop {
        if let Some(job) = db.run(move |s| s.claim_send(id, now(), 60)).await? {
            let outcome = sender.send(&job.reply).await;
            let outcome = if outcome == Outcome::Retryable && job.attempt >= 6 {
                Outcome::Rejected
            } else {
                outcome
            };
            if !matches!(outcome, Outcome::Sent(_)) {
                eprintln!("Outbound {} returned {:?}", job.reply.id, outcome);
            }
            db.run(move |s| s.settle(&job, outcome, now(), delay(job.attempt)))
                .await?;
        } else {
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}
struct Consumer {
    client: reqwest::Client,
    url: reqwest::Url,
    token: String,
}
#[derive(serde::Deserialize)]
struct Receipt {
    receipt: String,
    reply: Option<String>,
}
enum Decision {
    Accepted(Receipt),
    Retry,
    Fail,
}
impl Consumer {
    fn new() -> Result<Self> {
        let url = reqwest::Url::parse(&env::var("CONSUMER_URL")?)?;
        if url.scheme() != "https"
            && !(url.scheme() == "http" && matches!(url.host_str(), Some("127.0.0.1" | "[::1]")))
        {
            return Err("Use HTTPS or loopback HTTP for CONSUMER_URL".into());
        }
        let token = env::var("CONSUMER_TOKEN")?;
        if token.trim().is_empty() {
            return Err("CONSUMER_TOKEN must not be empty".into());
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(15))
            .build()?;
        Ok(Self { client, url, token })
    }
    async fn submit(&self, w: &Work) -> Decision {
        let response=self.client.post(self.url.clone()).bearer_auth(&self.token)
          .header("Idempotency-Key",&w.id).json(&json!({
            "delivery_id":w.id,"binding":w.binding,"target":w.target,"event":w.event,"can_reply":w.can_reply
          })).send().await;
        let Ok(res) = response else {
            return Decision::Retry;
        };
        match res.status().as_u16() {
            200..=299 => match res.json::<Receipt>().await {
                Ok(r) if !r.receipt.trim().is_empty() => Decision::Accepted(r),
                _ => Decision::Fail,
            },
            408 | 429 | 500..=599 => Decision::Retry,
            _ => Decision::Fail,
        }
    }
}

async fn consume(db: Queue, consumer: Arc<Consumer>) -> Result<()> {
    loop {
        let Some(w) = db.run(|s| s.claim(now(), 45)).await? else {
            tokio::time::sleep(Duration::from_millis(250)).await;
            continue;
        };
        let decision = consumer.submit(&w).await;
        let ack = db
            .run(move |s| match decision {
                Decision::Accepted(r) => {
                    let text = r
                        .reply
                        .as_deref()
                        .filter(|text| w.can_reply && !text.trim().is_empty());
                    s.complete(&w, now(), &r.receipt, text).map(|_| ())
                }
                Decision::Retry if w.attempt < 6 => s.retry(&w, now(), delay(w.attempt)),
                _ => {
                    eprintln!("Consumer failed delivery {}", w.id);
                    s.fail(&w, now())
                }
            })
            .await;
        if let Err(e) = ack {
            if matches!(
                e.downcast_ref::<threadport_sqlite::Error>(),
                Some(threadport_sqlite::Error::Stale)
            ) {
                continue;
            }
            return Err(e);
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    let [_, file, path] = args.as_slice() else {
        return Err("Usage: threadport-gateway <bindings.json> <queue.sqlite>".into());
    };
    let bindings: Vec<Binding> = serde_json::from_slice(&std::fs::read(file)?)?;
    if bindings.is_empty()
        || bindings
            .iter()
            .any(|b| !matches!(b.connection.as_str(), "github" | "feishu"))
    {
        return Err("Provide one or more github or feishu bindings".into());
    }
    let consumer = Arc::new(Consumer::new()?);
    let listener = tokio::net::TcpListener::bind((
        "127.0.0.1",
        env::var("PORT")
            .unwrap_or_else(|_| "8787".into())
            .parse::<u16>()?,
    ))
    .await?;
    let db = Queue(Arc::new(Mutex::new(Store::open(path)?)));
    let mut router = Router::new();
    let mut workers = tokio::task::JoinSet::new();
    let uses = |name: &str| bindings.iter().any(|b| b.connection == name);
    let replies = |name: &str| {
        bindings
            .iter()
            .any(|b| b.connection == name && b.reply && b.enabled)
    };
    let mut gh_send = None;
    let mut fs_send = None;
    if uses("github") {
        let source = github::Github::new(
            "github".into(),
            env::var("GITHUB_WEBHOOK_SECRET")?,
            env::var("GITHUB_BOT_LOGIN")?,
            env::var("GITHUB_BOT_ID")?.parse()?,
        )?;
        if replies("github") {
            gh_send = Some(source.sender(env::var("GITHUB_REPLY_TOKEN")?)?);
        }
        router = router.merge(
            Router::new()
                .route("/hooks/github", post(github_hook))
                .with_state((db.clone(), Arc::new(source))),
        );
    }
    if uses("feishu") {
        let source = feishu::Feishu::new(
            "feishu".into(),
            env::var("FEISHU_APP_ID")?,
            env::var("FEISHU_TENANT_KEY")?,
            env::var("FEISHU_BOT_OPEN_ID")?,
            env::var("FEISHU_ENCRYPT_KEY")?,
            env::var("FEISHU_VERIFICATION_TOKEN")?,
        )?;
        if replies("feishu") {
            fs_send = Some(source.sender(env::var("FEISHU_APP_SECRET")?)?);
        }
        router = router.merge(
            Router::new()
                .route("/hooks/feishu", post(feishu_hook))
                .with_state((db.clone(), Arc::new(source))),
        );
    }
    db.run(move |s| s.configure(&bindings)).await?;
    if let Some(sender) = gh_send {
        workers.spawn(outbound(db.clone(), "github", sender));
    }
    if let Some(sender) = fs_send {
        workers.spawn(outbound(db.clone(), "feishu", sender));
    }
    for _ in 0..4 {
        workers.spawn(consume(db.clone(), consumer.clone()));
    }
    eprintln!("Listening on {}", listener.local_addr()?);
    tokio::select! {
        server = axum::serve(listener,router) => server?,
        result = workers.join_next() => {
            let worker = result.ok_or("no workers")?;
            let result = worker?;
            result?;
        }
    }
    Ok(())
}
