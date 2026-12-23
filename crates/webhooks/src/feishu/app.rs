//! Self-built Feishu apps. Only public directory metadata is serializable.
pub use super::socket::State;
use super::{FeishuSender, field, http, slug};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use thiserror::Error;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Bot {
    pub open_id: String,
    pub name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Entry {
    pub id: String,
    pub name: String,
    pub tenant_key: String,
}

#[derive(Debug, Clone, Error)]
pub enum Error {
    #[error("Feishu App ID and App Secret required")]
    Credentials,
    #[error("Feishu {0} failed (code {1})")]
    Api(&'static str, i64),
    #[error("Feishu {0} unavailable")]
    Network(&'static str),
    #[error("Invalid Feishu {0} response")]
    Invalid(&'static str),
    #[error("Feishu bot identity changed")]
    Identity,
    #[error("Feishu group member list restricted by tenant policy")]
    Restricted,
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Clone)]
pub struct App {
    pub(super) sender: Arc<FeishuSender>,
    pub(super) origin: String,
}

/// A short-lived authenticated directory lookup. Never return the token to the UI.
pub struct Directory {
    app: App,
    token: String,
    pub bot: Bot,
}
pub(super) async fn response(req: reqwest::RequestBuilder, op: &'static str) -> Result<Value> {
    let res = req.send().await.map_err(|_| Error::Network(op))?;
    let status = res.status();
    let v: Value = res.json().await.map_err(|_| Error::Invalid(op))?;
    let code = v["code"].as_i64().ok_or(Error::Invalid(op))?;
    if code != 0 || !status.is_success() {
        return Err(Error::Api(
            op,
            if code == 0 {
                status.as_u16() as i64
            } else {
                code
            },
        ));
    }
    Ok(v)
}

impl App {
    pub fn new(connection: String, app_id: String, app_secret: String) -> Result<Self> {
        if connection.trim().is_empty() || !slug(&app_id) || app_secret.trim().is_empty() {
            return Err(Error::Credentials);
        }
        let origin = String::from("https://open.feishu.cn");
        Ok(Self {
            sender: Arc::new(FeishuSender {
                connection,
                app_id,
                app_secret,
                client: http().map_err(|_| Error::Network("client"))?,
                base: format!("{origin}/open-apis"),
            }),
            origin,
        })
    }
    pub fn sender(&self) -> Arc<FeishuSender> {
        self.sender.clone()
    }

    pub async fn directory(&self) -> Result<Directory> {
        let s = &self.sender;
        let auth = response(
            s.client
                .post(format!("{}/auth/v3/tenant_access_token/internal", s.base))
                .json(&json!({"app_id":s.app_id,"app_secret":s.app_secret})),
            "authentication",
        )
        .await?;
        let token = field(&auth, "/tenant_access_token")
            .map_err(|_| Error::Credentials)?
            .to_owned();
        let info = response(
            s.client
                .get(format!("{}/bot/v3/info", s.base))
                .bearer_auth(&token),
            "bot info",
        )
        .await?;
        let open_id = field(&info, "/bot/open_id").map_err(|_| Error::Invalid("bot info"))?;
        if !open_id.starts_with("ou_") {
            return Err(Error::Invalid("bot info"));
        }
        let bot = Bot {
            open_id: open_id.into(),
            name: info["bot"]["app_name"].as_str().unwrap_or(open_id).into(),
        };
        Ok(Directory {
            app: self.clone(),
            token,
            bot,
        })
    }
}

impl Directory {
    /// Groups in the bot's own tenant. External chats are not trusted for tenant discovery.
    pub async fn groups(&self) -> Result<Vec<Entry>> {
        self.list(None).await
    }
    pub async fn members(&self, chat_id: &str) -> Result<Vec<Entry>> {
        if !slug(chat_id) || !chat_id.starts_with("oc_") {
            return Err(Error::Invalid("chat ID"));
        }
        self.list(Some(chat_id)).await
    }
    async fn list(&self, chat: Option<&str>) -> Result<Vec<Entry>> {
        let s = &self.app.sender;
        let (url, op, id_key, prefix) = match chat {
            Some(id) => (
                format!("{}/im/v1/chats/{id}/members", s.base),
                "group members (im:chat.members:read)",
                "member_id",
                "ou_",
            ),
            None => (
                format!("{}/im/v1/chats", s.base),
                "group list (im:chat:read)",
                "chat_id",
                "oc_",
            ),
        };
        let mut out = Vec::new();
        let mut cursor = String::new();
        let mut tenant = None;
        // Fail explicitly rather than presenting a partial directory as complete.
        for _ in 0..100 {
            let mut req = s
                .client
                .get(&url)
                .bearer_auth(&self.token)
                .query(&[("page_size", "100")]);
            if chat.is_some() {
                req = req.query(&[("member_id_type", "open_id")]);
            }
            if !cursor.is_empty() {
                req = req.query(&[("page_token", &cursor)]);
            }
            let v = response(req, op).await?;
            let data = &v["data"];
            if data["trigger_security_conf_limit"] == true {
                return Err(Error::Restricted);
            }
            let items = match &data["items"] {
                Value::Array(items) => items,
                Value::Null if data.is_object() && data["has_more"] != true => return Ok(out),
                _ => return Err(Error::Invalid(op)),
            };
            for item in items {
                if chat.is_none()
                    && (item["external"] == true
                        || item["chat_mode"] == "p2p"
                        || item["chat_status"] == "dissolved")
                {
                    continue;
                }
                let id = item[id_key].as_str().ok_or(Error::Invalid(op))?;
                if !slug(id) || !id.starts_with(prefix) {
                    return Err(Error::Invalid(op));
                }
                let key = match item["tenant_key"].as_str().filter(|v| !v.is_empty()) {
                    Some(k) => k.to_owned(),
                    None => {
                        if tenant.is_none() {
                            let v = response(
                                s.client
                                    .get(format!("{}/tenant/v2/tenant/query", s.base))
                                    .bearer_auth(&self.token),
                                "tenant info",
                            )
                            .await?;
                            tenant = Some(
                                field(&v, "/data/tenant/tenant_key")
                                    .map_err(|_| Error::Invalid("tenant info"))?
                                    .to_owned(),
                            );
                        }
                        tenant.clone().ok_or(Error::Invalid("tenant info"))?
                    }
                };
                out.push(Entry {
                    id: id.into(),
                    name: item["name"]
                        .as_str()
                        .filter(|n| !n.is_empty())
                        .unwrap_or(id)
                        .into(),
                    tenant_key: key,
                });
            }
            if data["has_more"] != true {
                return Ok(out);
            }
            let next = field(data, "/page_token").map_err(|_| Error::Invalid(op))?;
            if next == cursor {
                return Err(Error::Invalid(op));
            }
            cursor = next.to_owned();
        }
        Err(Error::Invalid("directory pagination limit"))
    }
}
