//! Pull-specific reads. The caller owns polling, admission and durable checkpoints.
use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullState {
    Open,
    Closed,
    Merged,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullStatus {
    pub number: u64,
    pub state: PullState,
    pub head: String,
    pub branch: String,
    pub author: u64,
    pub head_repository: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Ord, PartialOrd)]
pub struct CheckRun {
    pub name: String,
    pub status: String,
    pub conclusion: Option<String>,
}

impl Api {
    pub async fn pull_status(&self, repo: &Repository, n: u64) -> Result<PullStatus> {
        let v = self
            .read(&format!(
                "repos/{}/pulls/{n}",
                repository_name(&repo.full_name)?
            ))
            .await?;
        if n == 0 || number(&v, "/number")? != n || number(&v, "/base/repo/id")? != repo.id {
            return Err(ApiError::Changed);
        }
        let state = match (field(&v, "/state")?, v["merged"].as_bool()) {
            ("open", Some(false)) => PullState::Open,
            ("closed", Some(true)) => PullState::Merged,
            ("closed", Some(false)) => PullState::Closed,
            _ => return Err(ApiError::Invalid),
        };
        Ok(PullStatus {
            number: n,
            state,
            head: field(&v, "/head/sha")?.into(),
            branch: field(&v, "/head/ref")?.into(),
            author: number(&v, "/user/id")?,
            head_repository: v.pointer("/head/repo/id").and_then(Value::as_u64),
        })
    }

    /// Reviews have no repository-wide since parameter. Retain the last
    /// partially filled page so later submissions are not missed. Event IDs
    /// match webhooks, allowing the normal inbox to remove overlap.
    pub async fn review_page(
        &self,
        connection: &str,
        bot: &Account,
        repo: &Repository,
        n: u64,
        page: u32,
        since: i64,
    ) -> Result<(Vec<Event>, bool)> {
        if n == 0 || page == 0 {
            return Err(ApiError::Invalid);
        }
        let v = self
            .read(&format!(
                "repos/{}/pulls/{n}/reviews?per_page=100&page={page}",
                repository_name(&repo.full_name)?
            ))
            .await?;
        let rows = v.as_array().ok_or(ApiError::Invalid)?;
        let mut events = Vec::new();
        let repository = json!({"id":repo.id,"full_name":repo.full_name});
        for row in rows {
            if row["user"]["type"] != "User" || row["submitted_at"].is_null() {
                continue;
            }
            let time = DateTime::parse_from_rfc3339(field(row, "/submitted_at")?)
                .map_err(|_| ApiError::Invalid)?
                .timestamp();
            if time < since {
                continue;
            }
            if let Inbound::Message(e) = normalize(
                connection,
                &bot.login,
                bot.id,
                "verdict",
                row,
                &repository,
                n,
            )? {
                events.push(e);
            }
        }
        Ok((events, rows.len() == 100))
    }

    pub async fn check_runs(&self, repo: &Repository, sha: &str) -> Result<Vec<CheckRun>> {
        if !matches!(sha.len(), 40 | 64) || !sha.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(ApiError::Invalid);
        }
        let mut checks = Vec::new();
        let mut page = 1;
        loop {
            let v = self
                .read(&format!(
                    "repos/{}/commits/{sha}/check-runs?per_page=100&page={page}",
                    repository_name(&repo.full_name)?
                ))
                .await?;
            let rows = v["check_runs"].as_array().ok_or(ApiError::Invalid)?;
            for row in rows {
                checks.push(CheckRun {
                    name: field(row, "/name")?.into(),
                    status: field(row, "/status")?.into(),
                    conclusion: row["conclusion"].as_str().map(String::from),
                });
            }
            if rows.len() < 100 || checks.len() as u64 >= number(&v, "/total_count")? {
                break;
            }
            page += 1;
        }
        checks.sort();
        Ok(checks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, routing::get};
    #[tokio::test]
    async fn pull_checks_and_reviews_are_pinned_and_normalized() {
        let router=Router::new()
          .route("/repos/team/app/pulls/8",get(||async{Json(json!({"number":8,"state":"closed","merged":true,"user":{"id":2},"head":{"ref":"topic","sha":"a".repeat(40),"repo":{"id":3}},"base":{"repo":{"id":3}}}))}))
          .route("/repos/team/app/pulls/8/reviews",get(||async{Json(json!([{"id":1,"state":"APPROVED","user":{"type":"User","id":11},"submitted_at":"2026-01-01T00:00:00Z"},{"id":2,"state":"PENDING","user":{"type":"User","id":11}}]))}))
          .route("/repos/team/app/commits/{sha}/check-runs",get(||async{Json(json!({"check_runs":[{"name":"tests","status":"completed","conclusion":"failure"}]}))}));
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut api = Api::new("fixture".into()).unwrap();
        api.base = format!("http://{}", socket.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
        let mut repo = Repository {
            id: 3,
            full_name: "team/app".into(),
            default_branch: "main".into(),
            push: true,
        };
        let bot = Account {
            id: 2,
            login: "helper".into(),
        };
        let status = api.pull_status(&repo, 8).await.unwrap();
        assert_eq!(status.state, PullState::Merged);
        assert_eq!(
            api.check_runs(&repo, &status.head).await.unwrap()[0]
                .conclusion
                .as_deref(),
            Some("failure")
        );
        assert!(api.check_runs(&repo, "../bad").await.is_err());
        let (events, more) = api
            .review_page("github", &bot, &repo, 8, 1, 0)
            .await
            .unwrap();
        assert!(!more);
        assert_eq!(events[0].id, "3:verdict:1");
        assert!(events[0].text.contains("approved"));
        assert!(
            api.review_page("github", &bot, &repo, 8, 1, 1800000000)
                .await
                .unwrap()
                .0
                .is_empty()
        );
        repo.id = 4;
        assert!(matches!(
            api.pull_status(&repo, 8).await,
            Err(ApiError::Changed)
        ));
        server.abort();
    }
}
