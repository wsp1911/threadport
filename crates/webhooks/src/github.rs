//! GitHub.com repository webhooks. New issues, PRs, comments and submitted reviews.
use crate::{Error, field, http, result, slug};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use threadport::{Event, Inbound, Outcome, Reply, Sender, Source};

mod api;
pub use api::*;

pub struct Request<'a> {
    pub body: &'a [u8],
    pub signature: &'a str,
    pub event: &'a str,
}

pub struct Github {
    connection: String,
    secret: String,
    login: String,
    bot_id: u64,
}
#[derive(Serialize, Deserialize)]
struct Address {
    repo: String,
    repository_id: u64,
    number: u64,
    review: Option<u64>,
}
fn number(v: &Value, key: &str) -> Result<u64, Error> {
    v.pointer(key)
        .and_then(Value::as_u64)
        .filter(|i| *i > 0)
        .ok_or(Error::Payload)
}
fn repo_name(s: &str) -> bool {
    s.split_once('/')
        .is_some_and(|(owner, repo)| slug(owner) && slug(repo))
}
impl Github {
    pub fn new(
        connection: String,
        secret: String,
        login: String,
        bot_id: u64,
    ) -> Result<Self, Error> {
        if connection.trim().is_empty() || secret.trim().is_empty() || !slug(&login) || bot_id == 0
        {
            return Err(Error::Config);
        }
        Ok(Self {
            connection,
            secret,
            login,
            bot_id,
        })
    }
    pub fn sender(&self, token: String) -> Result<GithubSender, Error> {
        if token.trim().is_empty() {
            return Err(Error::Config);
        }
        Ok(GithubSender {
            connection: self.connection.clone(),
            client: http()?,
            token,
            base: "https://api.github.com".into(),
        })
    }
}

impl Source for Github {
    type Input<'a> = Request<'a>;
    type Error = Error;
    fn receive(&self, r: Request<'_>) -> Result<Inbound, Error> {
        let signature = hex::decode(
            r.signature
                .strip_prefix("sha256=")
                .ok_or(Error::Unauthorized)?,
        )
        .map_err(|_| Error::Unauthorized)?;
        let mut mac =
            Hmac::<Sha256>::new_from_slice(self.secret.as_bytes()).map_err(|_| Error::Config)?;
        mac.update(r.body);
        mac.verify_slice(&signature)
            .map_err(|_| Error::Unauthorized)?;
        let v: Value = serde_json::from_slice(r.body).map_err(|_| Error::Payload)?;
        let action = v["action"].as_str().unwrap_or_default();
        let (kind, object, item) = match (r.event, action) {
            ("issues", "opened") => ("issue", &v["issue"], &v["issue"]),
            ("pull_request", "opened") => ("pr", &v["pull_request"], &v["pull_request"]),
            ("issue_comment", "created") => ("comment", &v["comment"], &v["issue"]),
            ("pull_request_review", "submitted") => ("verdict", &v["review"], &v["pull_request"]),
            ("pull_request_review_comment", "created") => {
                ("review", &v["comment"], &v["pull_request"])
            }
            _ => return Ok(Inbound::Ignored),
        };
        if v["sender"]["type"] != "User" {
            return Ok(Inbound::Ignored);
        }
        let actor = number(&v, "/sender/id")?;
        if number(object, "/user/id")? != actor {
            return Err(Error::Unauthorized);
        }
        normalize(
            &self.connection,
            &self.login,
            self.bot_id,
            kind,
            object,
            &v["repository"],
            number(item, "/number")?,
        )
    }
}

fn normalize(
    connection: &str,
    login: &str,
    bot_id: u64,
    kind: &str,
    object: &Value,
    repository: &Value,
    n: u64,
) -> Result<Inbound, Error> {
    let actor = number(object, "/user/id")?;
    let repo = field(repository, "/full_name")?;
    if !repo_name(repo) {
        return Err(Error::Payload);
    }
    let repository_id = number(repository, "/id")?;

    // REST's issue view of a PR uses a different object ID from a PR webhook.
    let id = if kind == "pr" {
        n
    } else {
        number(object, "/id")?
    };
    let review = (kind == "review").then(|| object["in_reply_to_id"].as_u64().unwrap_or(id));
    let mut path = vec![repository_id.to_string(), n.to_string()];
    if let Some(root) = review {
        path.push(root.to_string());
    }
    let raw = object["body"].as_str().unwrap_or_default();
    let verdict;
    let text = if kind == "verdict" {
        let state = field(object, "/state")?.to_ascii_lowercase();
        if !matches!(
            state.as_str(),
            "approved" | "changes_requested" | "commented"
        ) || (state == "commented" && raw.trim().is_empty())
        {
            return Ok(Inbound::Ignored);
        }
        verdict = format!("GitHub review ({state}): {raw}");
        &verdict
    } else {
        raw
    };
    if text.trim().is_empty() {
        return Ok(Inbound::Ignored);
    }
    // Require a leading command, avoiding mentions in examples or quoted discussions.
    let addressed = raw
        .split_whitespace()
        .next()
        .and_then(|s| s.strip_prefix('@'))
        .is_some_and(|s| {
            s.trim_end_matches([',', ':', '，', '：'])
                .eq_ignore_ascii_case(login)
        });
    let address = Address {
        repo: repo.into(),
        repository_id,
        number: n,
        review,
    };
    Ok(Inbound::Message(Event {
        connection: connection.into(),
        id: format!("{repository_id}:{kind}:{id}"),
        path,
        actor: actor.to_string(),
        addressed,
        from_self: actor == bot_id,
        text: text.into(),
        reply_to: Some(serde_json::to_string(&address).map_err(|_| Error::Payload)?),
    }))
}

pub struct GithubSender {
    connection: String,
    client: reqwest::Client,
    token: String,
    base: String,
}
impl Sender for GithubSender {
    async fn send(&self, reply: &Reply) -> Outcome {
        if reply.connection != self.connection {
            return Outcome::Rejected;
        }
        let Ok(a) = serde_json::from_str::<Address>(&reply.address) else {
            return Outcome::Rejected;
        };
        if !repo_name(&a.repo) {
            return Outcome::Rejected;
        }
        let repo = format!("{}/repos/{}", self.base, a.repo);
        // Refuse renamed or replaced repositories instead of following redirects.
        let Ok(res) = self.client.get(&repo).bearer_auth(&self.token).send().await else {
            return Outcome::Retryable;
        };
        if res.status().is_server_error() || res.status().as_u16() == 429 {
            return Outcome::Retryable;
        }
        if !res.status().is_success() {
            return Outcome::Rejected;
        }
        let Ok(info) = res.json::<Value>().await else {
            return Outcome::Retryable;
        };
        if info["id"] != a.repository_id {
            return Outcome::Rejected;
        }
        let url = match a.review {
            Some(root) => format!("{repo}/pulls/{}/comments/{root}/replies", a.number),
            None => format!("{repo}/issues/{}/comments", a.number),
        };
        result(
            self.client
                .post(url)
                .bearer_auth(&self.token)
                .json(&json!({"body":reply.text}))
                .send()
                .await,
            "/id",
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    #[tokio::test]
    async fn sends_to_original_review_thread() {
        let app = Router::new()
            .route("/repos/org/repo", get(|| async { Json(json!({"id":42})) }))
            .route(
                "/repos/org/repo/pulls/5/comments/19/replies",
                post(|Json(body): Json<Value>| async move {
                    assert_eq!(body["body"], "test");
                    Json(json!({"id":90}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut sender = Github::new("conn".into(), "secret".into(), "bot".into(), 7)
            .unwrap()
            .sender("token".into())
            .unwrap();
        sender.base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async { axum::serve(listener, app).await.unwrap() });
        let mut reply = Reply {
            id: "out".into(),
            connection: "conn".into(),
            address: json!({"repo":"org/repo","repository_id":42,"number":5,"review":19})
                .to_string(),
            text: "test".into(),
        };
        assert_eq!(sender.send(&reply).await, Outcome::Sent("90".into()));
        reply.address =
            json!({"repo":"org/repo","repository_id":43,"number":5,"review":19}).to_string();
        assert_eq!(sender.send(&reply).await, Outcome::Rejected);
        server.abort();
    }
}
