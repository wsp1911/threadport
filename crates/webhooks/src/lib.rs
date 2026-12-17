//! Verified webhook sources and optional HTTPS reply clients.
//! Give each tenant / installation its own connection ID and secret.
use reqwest::{Client, Response};
use serde_json::Value;
use std::time::Duration;
use thiserror::Error;
use threadport::Outcome;

pub mod feishu;
pub mod github;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum Error {
    #[error("invalid connector configuration")]
    Config,
    #[error("verification failed")]
    Unauthorized,
    #[error("invalid webhook payload")]
    Payload,
}
fn field<'a>(v: &'a Value, key: &str) -> Result<&'a str, Error> {
    v.pointer(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or(Error::Payload)
}
fn http() -> Result<Client, Error> {
    Client::builder()
        .timeout(Duration::from_secs(15))
        .redirect(reqwest::redirect::Policy::none())
        .user_agent("threadport/0.1")
        .build()
        .map_err(|_| Error::Config)
}
fn slug(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}
async fn result(response: Result<Response, reqwest::Error>, id_path: &str) -> Outcome {
    let response = match response {
        Ok(r) => r,
        Err(e) if e.is_connect() => return Outcome::Retryable,
        Err(_) => return Outcome::Unknown,
    };
    match response.status().as_u16() {
        200..=299 => {
            let Ok(v) = response.json::<Value>().await else {
                return Outcome::Unknown;
            };
            if v.get("code").is_some_and(|c| c != 0) {
                return Outcome::Rejected;
            }
            match v.pointer(id_path) {
                Some(Value::String(id)) if !id.is_empty() => Outcome::Sent(id.clone()),
                Some(Value::Number(id)) => Outcome::Sent(id.to_string()),
                _ => Outcome::Unknown,
            }
        }
        429 => Outcome::Retryable,
        408 | 500..=599 => Outcome::Unknown,
        _ => Outcome::Rejected,
    }
}
