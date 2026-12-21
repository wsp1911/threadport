//! Read the parent of an admitted mention, using only a pinned repository
//! and numeric event path. No API URL from a payload or prompt is followed.
use super::*;
use threadport::{ThreadMessage, ThreadPage, ThreadReader};

const PAGE: u32 = 10;

pub struct Conversation<'a> {
    api: &'a Api,
    repo: &'a Repository,
}

impl Api {
    pub fn conversation<'a>(&'a self, repo: &'a Repository) -> Conversation<'a> {
        Conversation { api: self, repo }
    }
}

fn message(value: &Value, limit: usize) -> Result<ThreadMessage> {
    let body = value["body"].as_str().unwrap_or_default();
    let text: String = body.chars().take(limit).collect();
    Ok(ThreadMessage {
        id: number(value, "/id")?.to_string(),
        author: value["user"]["login"]
            .as_str()
            .unwrap_or("[deleted]")
            .into(),
        truncated: text.len() != body.len(),
        text,
        location: value["path"].as_str().map(|path| {
            let line = value["line"]
                .as_u64()
                .or_else(|| value["original_line"].as_u64());
            line.map_or_else(|| path.into(), |n| format!("{path}:{n}"))
        }),
    })
}

fn positive(raw: &str) -> Result<u64> {
    raw.parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or(ApiError::Invalid)
}

impl ThreadReader for Conversation<'_> {
    type Error = ApiError;
    async fn read_thread(&self, event: &Event, page: Option<u32>) -> Result<ThreadPage> {
        let [repo, number_str, rest @ ..] = event.path.as_slice() else {
            return Err(ApiError::Invalid);
        };
        let slug = &self.repo.full_name;
        if !repo_name(slug) || positive(repo)? != self.repo.id || rest.len() > 1 || page == Some(0)
        {
            return Err(ApiError::Invalid);
        }
        let n = positive(number_str)?;
        let root = rest.first().map(|s| positive(s)).transpose()?;
        let repo_path = format!("repos/{slug}");
        let path = format!("{repo_path}/issues/{n}");
        let issue = self.api.read(&path).await?;
        if number(&issue, "/number")? != n
            || !field(&issue, "/repository_url")?
                .eq_ignore_ascii_case(&format!("https://api.github.com/{repo_path}"))
        {
            return Err(ApiError::Changed);
        }
        let pr = issue["pull_request"].is_object();
        if root.is_some() && !pr {
            return Err(ApiError::Changed);
        }
        let count = u32::try_from(issue["comments"].as_u64().ok_or(ApiError::Invalid)?)
            .map_err(|_| ApiError::Invalid)?;
        let last = count.div_ceil(PAGE).max(1);
        let index = page.unwrap_or(last);
        if index > last {
            return Err(ApiError::Invalid);
        }
        let mut result = ThreadPage {
            resource: format!("{slug}#{n}"),
            kind: if pr { "pull_request" } else { "issue" }.into(),
            url: format!(
                "https://github.com/{slug}/{}/{n}",
                if pr { "pull" } else { "issues" }
            ),
            title: field(&issue, "/title")?.into(),
            state: field(&issue, "/state")?.into(),
            topic: message(&issue, 12000)?,
            messages: vec![],
            page: index,
            previous: (index > 1).then_some(index - 1),
            next: (index < last).then_some(index + 1),
            warning: None,
        };
        if let Some(root) = root {
            let trigger = positive(
                event
                    .id
                    .strip_prefix(&format!("{repo}:review:"))
                    .ok_or(ApiError::Invalid)?,
            )?;
            for id in [root, trigger] {
                if result.messages.iter().any(|m| m.id == id.to_string()) {
                    continue;
                }
                let review = self
                    .api
                    .read(&format!("{repo_path}/pulls/comments/{id}"))
                    .await?;
                if number(&review, "/id")? != id
                    || !field(&review, "/pull_request_url")?.eq_ignore_ascii_case(&format!(
                        "https://api.github.com/{repo_path}/pulls/{n}"
                    ))
                    || (id != root && number(&review, "/in_reply_to_id")? != root)
                {
                    return Err(ApiError::Changed);
                }
                result.messages.push(message(&review, 3000)?);
            }
        }
        if count > 0 {
            let comments = self
                .api
                .read(&format!("{path}/comments?per_page={PAGE}&page={index}"))
                .await;
            match comments {
                Ok(Value::Array(rows)) => {
                    for row in rows.iter().take(PAGE as usize) {
                        if !field(row, "/issue_url")?
                            .eq_ignore_ascii_case(&format!("https://api.github.com/{path}"))
                        {
                            return Err(ApiError::Changed);
                        }
                        result.messages.push(message(row, 1200)?);
                    }
                }
                _ => {
                    result.warning = Some(
                        "Discussion unavailable. Only the topic and any loaded review are shown."
                            .into(),
                    )
                }
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, routing::get};
    #[tokio::test]
    async fn resolves_a_bare_mention_and_review_only_in_the_bound_repository() {
        let base = "https://api.github.com/repos/team/app";
        let router=Router::new()
          .route("/repos/team/app/issues/8",get(move ||async move {Json(json!({
            "repository_url":base,"number":8,"id":22,"title":"add an AGENTS.MD","body":"add an AGENTS.MD",
            "user":{"login":"alice"},"state":"open","comments":11
          }))}))
          .route("/repos/team/app/issues/8/comments",get(move ||async move {Json(json!([
             {"issue_url":format!("{base}/issues/8"),"id":77,"user":{"login":"alice"},"body":"@helper "}
          ]))}))
          .route("/repos/team/app/issues/9",get(move ||async move {Json(json!({
            "repository_url":base,"number":9,"id":23,"title":"Review change","body":null,
            "user":{"login":"alice"},"state":"open","comments":0,"pull_request":{}
          }))}))
          .route("/repos/team/app/pulls/comments/5",get(move ||async move {Json(json!({
            "id":5,"pull_request_url":format!("{base}/pulls/9"),"path":"lib.rs","line":42,"body":"why?"
          }))}))
          .route("/repos/team/app/pulls/comments/6",get(move ||async move {Json(json!({
            "id":6,"pull_request_url":format!("{base}/pulls/9"),"in_reply_to_id":5,"body":"@helper check"
          }))}));
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut api = Api::new("fixture".into()).unwrap();
        api.base = format!("http://{}", socket.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(socket, router).await.unwrap() });
        let repo = Repository {
            id: 3,
            full_name: "team/app".into(),
            push: false,
            default_branch: "main".into(),
        };
        let bot = Account {
            id: 2,
            login: "helper".into(),
        };
        let Inbound::Message(mut event)=super::super::message(&bot,"gh",&repo, Stream::Comments,&json!({
            "id":77,"user":{"id":4,"type":"User"},"body":"@helper ","issue_url":format!("{base}/issues/8")
        })).unwrap() else { panic!() };
        let reader = api.conversation(&repo);
        let result = reader.read_thread(&event, None).await.unwrap();
        assert_eq!(result.title, "add an AGENTS.MD");
        assert_eq!(result.topic.text, result.title);
        assert_eq!(result.messages[0].text, event.text);
        assert_eq!(result.previous, Some(1));
        assert_eq!(
            reader.read_thread(&event, Some(1)).await.unwrap().next,
            Some(2)
        );
        assert!(reader.read_thread(&event, Some(3)).await.is_err());
        event.path[0] = "4".into();
        assert!(reader.read_thread(&event, None).await.is_err());
        event.path = vec!["3".into(), "9".into(), "5".into()];
        event.id = "3:review:6".into();
        let result = reader.read_thread(&event, None).await.unwrap();
        assert_eq!(result.kind, "pull_request");
        assert_eq!(result.messages[0].location.as_deref(), Some("lib.rs:42"));
        assert_eq!(result.messages[1].text, "@helper check");
        server.abort();
    }
}
