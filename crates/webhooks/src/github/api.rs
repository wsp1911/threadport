//! Outbound-only GitHub.com access. The host supplies credentials and
//! checkpoints. A checkpoint is committed only after durable inbox admission.
use super::*;
mod activity;
mod conversation;
pub use activity::*;
use chrono::{DateTime, SecondsFormat, Utc};
pub use conversation::Conversation;
use reqwest::header::{ETAG, IF_NONE_MATCH, LINK, RETRY_AFTER};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("invalid GitHub repository, login or API response")]
    Invalid,
    #[error("GitHub request failed, check network and proxy settings")]
    Network,
    #[error("GitHub returned HTTP {0}, check account and repository access")]
    Http(u16),
    #[error("GitHub rate limit, retry in {0}s")]
    Limited(u64),
    #[error("GitHub identity changed, reconnect explicitly")]
    Changed,
}
type Result<T> = std::result::Result<T, ApiError>;
impl From<Error> for ApiError {
    fn from(_: Error) -> Self {
        Self::Invalid
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Account {
    pub id: u64,
    pub login: String,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Repository {
    pub id: u64,
    pub full_name: String,
    pub push: bool,
    pub default_branch: String,
}
pub fn repository_name(input: &str) -> Result<&str> {
    let raw = input.trim().trim_end_matches('/');
    let path = [
        "https://github.com/",
        "git@github.com:",
        "ssh://git@github.com/",
    ]
    .iter()
    .find_map(|prefix| raw.strip_prefix(prefix))
    .unwrap_or(raw);
    let name = path.strip_suffix(".git").unwrap_or(path);
    if !repo_name(name) {
        return Err(ApiError::Invalid);
    }
    Ok(name)
}
#[derive(Clone)]
pub struct Api {
    client: reqwest::Client,
    base: String,
    token: String,
}
impl Api {
    pub fn new(token: String) -> Result<Self> {
        if token.trim().is_empty() {
            return Err(ApiError::Invalid);
        }
        Ok(Self {
            client: http()?,
            base: "https://api.github.com".into(),
            token,
        })
    }
    fn get(&self, path: &str) -> reqwest::RequestBuilder {
        self.client
            .get(format!("{}/{}", self.base, path))
            .bearer_auth(&self.token)
    }
    async fn read(&self, path: &str) -> Result<Value> {
        checked(self.get(path))
            .await?
            .json()
            .await
            .map_err(|_| ApiError::Invalid)
    }
    pub async fn account(&self) -> Result<Account> {
        identity(self.read("user").await?)
    }
    pub async fn user(&self, login: &str) -> Result<Account> {
        let login = login.trim().trim_start_matches('@');
        if !slug(login) {
            return Err(ApiError::Invalid);
        }
        let user = identity(self.read(&format!("users/{login}")).await?)?;
        if !user.login.eq_ignore_ascii_case(login) {
            return Err(ApiError::Changed);
        }
        Ok(user)
    }
    pub async fn repository(&self, input: &str) -> Result<Repository> {
        let name = repository_name(input)?;
        let repo = repository(self.read(&format!("repos/{name}")).await?)?;
        if !repo.full_name.eq_ignore_ascii_case(name) {
            return Err(ApiError::Changed);
        }
        Ok(repo)
    }
    pub fn sender(&self, connection: &str) -> GithubSender {
        GithubSender {
            connection: connection.into(),
            client: self.client.clone(),
            token: self.token.clone(),
            base: self.base.clone(),
        }
    }
    pub async fn commit_exists(&self, repo: &Repository, sha: &str) -> Result<bool> {
        if !slug(sha) || !repo_name(&repo.full_name) {
            return Err(ApiError::Invalid);
        }
        Ok(self
            .read(&format!("repos/{}/commits/{sha}", repo.full_name))
            .await?["sha"]
            == sha)
    }
    pub async fn draft(&self, repo: &Repository, head: &str, title: &str) -> Result<Value> {
        if !repo_name(&repo.full_name) {
            return Err(ApiError::Invalid);
        }
        let req = self
            .client
            .post(format!("{}/repos/{}/pulls", self.base, repo.full_name))
            .bearer_auth(&self.token)
            .json(&json!({"head":head,"base":repo.default_branch,"title":title,"draft":true}));
        checked(req)
            .await?
            .json()
            .await
            .map_err(|_| ApiError::Invalid)
    }
    pub async fn pulls(&self, repo: &Repository, head: &str) -> Result<Vec<Value>> {
        let (owner, _) = repository_name(&repo.full_name)?
            .split_once('/')
            .ok_or(ApiError::Invalid)?;
        checked(
            self.get(&format!("repos/{}/pulls", repo.full_name))
                .query(&[("state", "all"), ("head", &format!("{owner}:{head}"))]),
        )
        .await?
        .json()
        .await
        .map_err(|_| ApiError::Invalid)
    }
}
fn identity(v: Value) -> Result<Account> {
    let user: Account = serde_json::from_value(v).map_err(|_| ApiError::Invalid)?;
    if user.id == 0 || !slug(&user.login) {
        return Err(ApiError::Invalid);
    }
    Ok(user)
}
fn repository(v: Value) -> Result<Repository> {
    let full_name = field(&v, "/full_name")?;
    if !repo_name(full_name) {
        return Err(ApiError::Invalid);
    }
    Ok(Repository {
        id: number(&v, "/id")?,
        full_name: full_name.into(),
        push: v["permissions"]["push"] == true,
        default_branch: field(&v, "/default_branch")?.into(),
    })
}
async fn checked(req: reqwest::RequestBuilder) -> Result<reqwest::Response> {
    let res = req.send().await.map_err(|_| ApiError::Network)?;
    let status = res.status().as_u16();
    let headers = res.headers();
    let seconds = |k: &str| {
        headers
            .get(k)
            .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
    };
    if status == 429
        || status == 403
            && (seconds("x-ratelimit-remaining") == Some(0) || headers.contains_key(RETRY_AFTER))
    {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        return Err(ApiError::Limited(
            seconds("retry-after")
                .or_else(|| seconds("x-ratelimit-reset").map(|t| t.saturating_sub(now)))
                .unwrap_or(60)
                .max(1),
        ));
    }
    if !res.status().is_success() && status != 304 {
        return Err(ApiError::Http(status));
    }
    Ok(res)
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Cursor {
    repository: u64,
    account: u64,
    start: i64,
    since: i64,
    etag: Option<String>,
    stream: Stream,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Stream {
    Issues,
    Comments,
    Reviews,
}
impl Stream {
    pub const ALL: [Self; 3] = [Self::Issues, Self::Comments, Self::Reviews];
    pub fn path(self) -> &'static str {
        match self {
            Self::Issues => "issues",
            Self::Comments => "issues/comments",
            Self::Reviews => "pulls/comments",
        }
    }
}
impl Cursor {
    pub fn new(repo: &Repository, bot: &Account, stream: Stream, start: i64) -> Self {
        Self {
            repository: repo.id,
            account: bot.id,
            start,
            since: start.saturating_sub(1),
            etag: None,
            stream,
        }
    }
}
pub struct Batch {
    pub events: Vec<Event>,
    pub next: Cursor,
    pub minimum_interval: u64,
}
fn timestamp(item: &Value, key: &str) -> Result<i64> {
    DateTime::parse_from_rfc3339(field(item, key)?)
        .map(|t| t.timestamp())
        .map_err(|_| ApiError::Invalid)
}
fn message(
    bot: &Account,
    conn: &str,
    repo: &Repository,
    stream: Stream,
    v: &Value,
) -> Result<Inbound> {
    if v["user"]["type"] != "User" {
        return Ok(Inbound::Ignored);
    }
    let (kind, n) = match stream {
        Stream::Issues => (
            if v["pull_request"].is_object() {
                "pr"
            } else {
                "issue"
            },
            number(v, "/number")?,
        ),
        _ => {
            let (key, kind, collection) = if stream == Stream::Reviews {
                ("/pull_request_url", "review", "pulls")
            } else {
                ("/issue_url", "comment", "issues")
            };
            let prefix = format!(
                "https://api.github.com/repos/{}/{collection}/",
                repo.full_name
            );
            let n = field(v, key)?
                .strip_prefix(&prefix)
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|n| *n > 0)
                .ok_or(ApiError::Invalid)?;
            (kind, n)
        }
    };
    Ok(normalize(
        conn,
        &bot.login,
        bot.id,
        kind,
        v,
        &json!({"id":repo.id,"full_name":repo.full_name}),
        n,
    )?)
}
impl Api {
    /// Read one independent stream. Never follow untrusted pagination URLs.
    /// One changed page invalidates a single-page ETag. A failed page leaves
    /// the caller's old watermark intact. The inbox deduplicates the overlap.
    pub async fn poll(
        &self,
        connection: &str,
        bot: &Account,
        repo: &Repository,
        cursor: &Cursor,
    ) -> Result<Batch> {
        if repo.id != cursor.repository || bot.id != cursor.account || !repo_name(&repo.full_name) {
            return Err(ApiError::Changed);
        }
        let remote = self.repository(&repo.full_name).await?;
        if remote.id != repo.id {
            return Err(ApiError::Changed);
        }
        let mut next = cursor.clone();
        let mut newest = cursor.since;
        let mut messages = Vec::new();
        let since = DateTime::<Utc>::from_timestamp(cursor.since, 0)
            .ok_or(ApiError::Invalid)?
            .to_rfc3339_opts(SecondsFormat::Secs, true);
        let mut minimum_interval = 0;
        let mut page = 1;
        loop {
            let mut request = self
                .get(&format!(
                    "repos/{}/{}",
                    repo.full_name,
                    cursor.stream.path()
                ))
                .query(&[
                    ("sort", "updated"),
                    ("direction", "asc"),
                    ("per_page", "100"),
                    ("since", &since),
                    ("page", &page.to_string()),
                ]);
            if cursor.stream == Stream::Issues {
                request = request.query(&[("state", "all")]);
            }
            if let (1, Some(tag)) = (page, &cursor.etag) {
                request = request.header(IF_NONE_MATCH, tag);
            }
            let response = checked(request).await?;
            let header = |k: &str| response.headers().get(k).and_then(|v| v.to_str().ok());
            minimum_interval = minimum_interval.max(
                header("x-poll-interval")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0),
            );
            if response.status().as_u16() == 304 {
                break;
            }
            let more = header(LINK.as_str()).is_some_and(|v| v.contains("rel=\"next\""));
            next.etag = if page == 1 && !more {
                header(ETAG.as_str()).map(str::to_owned)
            } else {
                None
            };
            let items: Vec<Value> = response.json().await.map_err(|_| ApiError::Invalid)?;
            for v in items {
                newest = newest.max(timestamp(&v, "/updated_at")?);
                let created = timestamp(&v, "/created_at")?;
                if created < cursor.start {
                    continue;
                }
                if let Inbound::Message(event) = message(bot, connection, repo, cursor.stream, &v)?
                {
                    messages.push((created, event));
                }
            }
            if !more {
                break;
            }
            page += 1;
        }
        // A full-name transfer while reading cannot redirect old grants.
        if !messages.is_empty() && self.repository(&repo.full_name).await?.id != repo.id {
            return Err(ApiError::Changed);
        }
        next.since = cursor.since.max(newest.saturating_sub(5));
        if next.since != cursor.since {
            next.etag = None;
        }
        messages.sort_by_key(|(created, _)| *created);
        Ok(Batch {
            events: messages.into_iter().map(|(_, e)| e).collect(),
            next,
            minimum_interval,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::Query,
        http::{HeaderMap, StatusCode},
        routing::get,
    };
    use std::collections::HashMap;

    #[test]
    fn normalized_names_and_stable_reviews() {
        for value in [
            "https://github.com/team/app/",
            "git@github.com:team/app.git",
            "team/app",
        ] {
            assert_eq!(repository_name(value).unwrap(), "team/app");
        }
        for invalid in ["../app", "https://other.com/a/b", "repo", "a/b/issues"] {
            assert!(repository_name(invalid).is_err());
        }
        let bot = Account {
            id: 2,
            login: "helper".into(),
        };
        let repo = Repository {
            id: 3,
            full_name: "team/app".into(),
            push: true,
            default_branch: "main".into(),
        };
        let review = json!({"id":7,"user":{"id":1,"type":"User"},"body":"@helper hi","in_reply_to_id":4,"pull_request_url":"https://api.github.com/repos/team/app/pulls/55"});
        let Inbound::Message(event) = message(&bot, "gh", &repo, Stream::Reviews, &review).unwrap()
        else {
            panic!()
        };
        assert_eq!(event.id, "3:review:7");
        assert_eq!(event.path, ["3", "55", "4"]);
        assert!(event.addressed);
        assert_eq!(event.actor, "1");
        let mut pr = review;
        pr["number"] = json!(55);
        pr["pull_request"] = json!({});
        let Inbound::Message(event) = message(&bot, "gh", &repo, Stream::Issues, &pr).unwrap()
        else {
            panic!()
        };
        assert_eq!(event.id, "3:pr:55");
    }

    #[tokio::test]
    async fn pages_overlap_and_limits() {
        let router=Router::new()
            .route("/user",get(||async{Json(json!({"id":2,"login":"helper"}))}))
            .route("/repos/team/app",get(||async{Json(json!({"id":3,"full_name":"team/app","default_branch":"main","permissions":{"push":true}}))}))
            .route("/repos/team/app/issues",get(|headers:HeaderMap,Query(q):Query<HashMap<String,String>>|async move{
                assert_eq!(headers["authorization"],"Bearer fixture");
                if headers.contains_key("if-none-match"){return (StatusCode::NOT_MODIFIED,HeaderMap::new(),Json(json!([])))}
                let page=q["page"].parse::<u64>().unwrap();
                let date="2026-01-01T00:00:00Z";
                let mut h=HeaderMap::new();
                if page==1{h.insert("link","<https://other.invalid/>; rel=\"next\"".parse().unwrap());}
                h.insert("x-poll-interval","100".parse().unwrap());
                (StatusCode::OK,h,Json(json!([{"created_at":date,"updated_at":date,"id":page,"number":page,"user":{"type":"User","id":1},"body":"@helper hi"}])))
            }))
            .route("/repos/team/app/issues/comments",get(||async{(StatusCode::FORBIDDEN,[("retry-after","121")])}));
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut api = Api::new("fixture".into()).unwrap();
        api.base = format!("http://{}", socket.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
        let bot = api.account().await.unwrap();
        let repo = api.repository("team/app").await.unwrap();
        let cursor = Cursor::new(&repo, &bot, Stream::Issues, 0);
        let batch = api.poll("gh", &bot, &repo, &cursor).await.unwrap();
        assert_eq!(batch.events.len(), 2);
        assert_eq!(batch.minimum_interval, 100);
        assert_eq!(batch.next.since, 1767225595);
        assert!(batch.next.etag.is_none());
        let mut unchanged = batch.next;
        unchanged.etag = Some("fixture".into());
        assert!(
            api.poll("gh", &bot, &repo, &unchanged)
                .await
                .unwrap()
                .events
                .is_empty()
        );
        let late = Cursor::new(&repo, &bot, Stream::Issues, 1767225601);
        assert!(
            api.poll("gh", &bot, &repo, &late)
                .await
                .unwrap()
                .events
                .is_empty()
        );
        let comments = Cursor::new(&repo, &bot, Stream::Comments, 0);
        assert!(matches!(
            api.poll("gh", &bot, &repo, &comments).await,
            Err(ApiError::Limited(121))
        ));
        server.abort();
    }
}
