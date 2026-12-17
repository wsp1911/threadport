//! Encrypted Feishu event subscriptions (schema 2.0), text messages only.
use crate::{Error, field, http, result, slug};
use aes::cipher::{BlockDecryptMut, KeyIvInit, block_padding::Pkcs7};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use threadport::{Event, Inbound, Outcome, Reply, Sender, Source};

pub struct Request<'a> {
    pub body: &'a [u8],
    pub timestamp: &'a str,
    pub nonce: &'a str,
    pub signature: &'a str,
    pub now: i64,
}

pub struct Feishu {
    connection: String,
    app_id: String,
    tenant: String,
    bot_open_id: String,
    key: String,
    token: String,
}
impl Feishu {
    pub fn new(
        connection: String,
        app_id: String,
        tenant: String,
        bot_open_id: String,
        key: String,
        token: String,
    ) -> Result<Self, Error> {
        if [&connection, &app_id, &tenant, &bot_open_id, &key, &token]
            .iter()
            .any(|s| s.trim().is_empty())
        {
            return Err(Error::Config);
        }
        Ok(Self {
            connection,
            app_id,
            tenant,
            bot_open_id,
            key,
            token,
        })
    }
    pub fn sender(&self, app_secret: String) -> Result<FeishuSender, Error> {
        if app_secret.trim().is_empty() {
            return Err(Error::Config);
        }
        Ok(FeishuSender {
            connection: self.connection.clone(),
            app_id: self.app_id.clone(),
            app_secret,
            client: http()?,
            base: "https://open.feishu.cn/open-apis".into(),
        })
    }
    fn decode(&self, body: &[u8]) -> Result<Value, Error> {
        let envelope: Value = serde_json::from_slice(body).map_err(|_| Error::Unauthorized)?;
        let mut encrypted = STANDARD
            .decode(envelope["encrypt"].as_str().ok_or(Error::Unauthorized)?)
            .map_err(|_| Error::Unauthorized)?;
        let (iv, data) = encrypted
            .split_at_mut_checked(16)
            .ok_or(Error::Unauthorized)?;
        let key = Sha256::digest(self.key.as_bytes());
        let clear = cbc::Decryptor::<aes::Aes256>::new_from_slices(&key, iv)
            .map_err(|_| Error::Unauthorized)?
            .decrypt_padded_mut::<Pkcs7>(data)
            .map_err(|_| Error::Unauthorized)?;
        serde_json::from_slice(clear).map_err(|_| Error::Unauthorized)
    }
    fn verify_token(&self, value: &Value) -> Result<(), Error> {
        let token = value.as_str().ok_or(Error::Unauthorized)?;
        if self.token.as_bytes().ct_eq(token.as_bytes()).into() {
            Ok(())
        } else {
            Err(Error::Unauthorized)
        }
    }
}
impl Source for Feishu {
    type Input<'a> = Request<'a>;
    type Error = Error;
    fn receive(&self, r: Request<'_>) -> Result<Inbound, Error> {
        let signed = !r.signature.is_empty();
        if signed {
            let time = r
                .timestamp
                .parse::<i64>()
                .map_err(|_| Error::Unauthorized)?;
            if r.nonce.is_empty() || time.abs_diff(r.now) > 300 {
                return Err(Error::Unauthorized);
            }
            let sig = hex::decode(r.signature).map_err(|_| Error::Unauthorized)?;
            let expected = Sha256::new()
                .chain_update(r.timestamp)
                .chain_update(r.nonce)
                .chain_update(&self.key)
                .chain_update(r.body)
                .finalize();
            if !bool::from(expected[..].ct_eq(&sig)) {
                return Err(Error::Unauthorized);
            }
        }
        let v = self.decode(r.body)?;
        // URL verification can precede signed deliveries. It never produces a message.
        if v["type"] == "url_verification" {
            self.verify_token(&v["token"])?;
            return Ok(Inbound::Challenge(field(&v, "/challenge")?.into()));
        }
        if !signed {
            return Err(Error::Unauthorized);
        }
        let h = &v["header"];
        self.verify_token(&h["token"])?;
        if h["app_id"] != self.app_id || h["tenant_key"] != self.tenant {
            return Err(Error::Unauthorized);
        }
        if v["schema"] != "2.0" || h["event_type"] != "im.message.receive_v1" {
            return Ok(Inbound::Ignored);
        }
        let sender = &v["event"]["sender"];
        let m = &v["event"]["message"];
        if sender["sender_type"] != "user" || m["message_type"] != "text" {
            return Ok(Inbound::Ignored);
        }
        let actor = field(sender, "/sender_id/open_id")?;
        let id = field(m, "/message_id")?;
        let root = m["root_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(id);
        let content: Value =
            serde_json::from_str(field(m, "/content")?).map_err(|_| Error::Payload)?;
        let addressed = m["chat_type"] == "p2p"
            || m["mentions"]
                .as_array()
                .is_some_and(|items| items.iter().any(|i| i["id"]["open_id"] == self.bot_open_id));
        Ok(Inbound::Message(Event {
            connection: self.connection.clone(),
            id: id.into(),
            path: vec![field(m, "/chat_id")?.into(), root.into()],
            actor: actor.into(),
            addressed,
            from_self: actor == self.bot_open_id,
            text: field(&content, "/text")?.into(),
            reply_to: Some(id.into()),
        }))
    }
}

pub struct FeishuSender {
    connection: String,
    app_id: String,
    app_secret: String,
    client: reqwest::Client,
    base: String,
}
impl Sender for FeishuSender {
    async fn send(&self, reply: &Reply) -> Outcome {
        if reply.connection != self.connection || !slug(&reply.address) {
            return Outcome::Rejected;
        }
        let auth = self
            .client
            .post(format!(
                "{}/auth/v3/tenant_access_token/internal",
                self.base
            ))
            .json(&json!({"app_id":self.app_id,"app_secret":self.app_secret}))
            .send()
            .await;
        let Ok(auth) = auth else {
            return Outcome::Retryable;
        };
        if auth.status().is_server_error() || auth.status().as_u16() == 429 {
            return Outcome::Retryable;
        }
        if !auth.status().is_success() {
            return Outcome::Rejected;
        }
        let Ok(auth) = auth.json::<Value>().await else {
            return Outcome::Retryable;
        };
        let Ok(token) = field(&auth, "/tenant_access_token") else {
            return Outcome::Rejected;
        };
        let url = format!("{}/im/v1/messages/{}/reply", self.base, reply.address);
        let data = json!({"msg_type":"text","content":json!({"text":reply.text}).to_string(),"uuid":reply.id});
        result(
            self.client
                .post(url)
                .bearer_auth(token)
                .json(&data)
                .send()
                .await,
            "/data/message_id",
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Json, Router, http::HeaderMap, routing::post};
    #[tokio::test]
    async fn issues_tenant_token_and_replies_to_source_message() {
        let app = Router::new()
            .route(
                "/auth/v3/tenant_access_token/internal",
                post(|| async { Json(json!({"tenant_access_token":"access"})) }),
            )
            .route(
                "/im/v1/messages/om_1/reply",
                post(|h: HeaderMap, Json(body): Json<Value>| async move {
                    assert_eq!(h["authorization"], "Bearer access");
                    assert_eq!(body["uuid"], "out");
                    assert_eq!(body["content"], r#"{"text":"test"}"#);
                    Json(json!({"code":0,"data":{"message_id":"sent"}}))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut sender = Feishu::new(
            "chat".into(),
            "app".into(),
            "tenant".into(),
            "bot".into(),
            "key".into(),
            "token".into(),
        )
        .unwrap()
        .sender("secret".into())
        .unwrap();
        sender.base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async { axum::serve(listener, app).await.unwrap() });
        let reply = Reply {
            id: "out".into(),
            connection: "chat".into(),
            address: "om_1".into(),
            text: "test".into(),
        };
        assert_eq!(sender.send(&reply).await, Outcome::Sent("sent".into()));
        server.abort();
    }
}
