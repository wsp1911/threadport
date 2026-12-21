//! Transport-neutral routing. One input has at most one primary consumer.
//! Only trusted adapters may produce events. A target can be any application type.
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Namespaced by an immutable connection instance (including tenant).
/// The event ID identifies a logical event, not a transport delivery attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub connection: String,
    pub id: String,
    /// IDs ordered from broad to narrow, e.g. repository, issue, review thread.
    pub path: Vec<String>,
    pub actor: String,
    pub addressed: bool,
    pub from_self: bool,
    pub text: String,
    /// Provider-owned return address. Never take this from consumer output.
    pub reply_to: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding<T = String> {
    pub id: String,
    pub connection: String,
    pub path: Vec<String>,
    pub target: T,
    pub actors: Vec<String>,
    pub enabled: bool,
    pub require_addressed: bool,
    pub reply: bool,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    #[error("missing or invalid identity or scope")]
    Invalid,
    #[error("event originated from this connection")]
    SelfEvent,
    #[error("no matching scope")]
    Unmatched,
    #[error("ambiguous binding")]
    Conflict,
    #[error("binding paused")]
    Paused,
    #[error("actor not admitted")]
    Unauthorized,
    #[error("explicit address required")]
    NotAddressed,
    #[error("no return address")]
    MissingReplyAddress,
}

fn valid_path(path: &[String]) -> bool {
    !path.is_empty() && path.iter().all(|part| !part.trim().is_empty())
}

impl<T> Binding<T> {
    pub fn validate(&self) -> Result<(), Rejection> {
        if self.id.trim().is_empty()
            || self.connection.trim().is_empty()
            || !valid_path(&self.path)
            || self.actors.iter().any(|a| a.trim().is_empty())
        {
            return Err(Rejection::Invalid);
        }
        Ok(())
    }
}

impl Event {
    pub fn validate(&self) -> Result<(), Rejection> {
        if self.id.trim().is_empty()
            || self.actor.trim().is_empty()
            || self.connection.trim().is_empty()
            || !valid_path(&self.path)
        {
            return Err(Rejection::Invalid);
        }
        Ok(())
    }
}

/// Resolve scope *before* authorization. A narrow deny must shadow a broad allow.
pub fn route<'a, T>(
    event: &Event,
    bindings: &'a [Binding<T>],
) -> Result<&'a Binding<T>, Rejection> {
    event.validate()?;
    if event.from_self {
        return Err(Rejection::SelfEvent);
    }
    let mut best: Option<&Binding<T>> = None;
    let mut conflict = false;
    for rule in bindings
        .iter()
        .filter(|b| b.connection == event.connection && event.path.starts_with(&b.path))
    {
        rule.validate()?;
        match best {
            Some(prev) if prev.path.len() > rule.path.len() => continue,
            Some(prev) if prev.path.len() == rule.path.len() => conflict = true,
            _ => {
                best = Some(rule);
                conflict = false;
            }
        }
    }
    if conflict {
        return Err(Rejection::Conflict);
    }
    let rule = best.ok_or(Rejection::Unmatched)?;
    if !rule.enabled {
        return Err(Rejection::Paused);
    }
    if !rule.actors.contains(&event.actor) {
        return Err(Rejection::Unauthorized);
    }
    if rule.require_addressed && !event.addressed {
        return Err(Rejection::NotAddressed);
    }
    if rule.reply
        && event
            .reply_to
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
    {
        return Err(Rejection::MissingReplyAddress);
    }
    Ok(rule)
}

/// Ingress may also represent a platform handshake or an irrelevant event.
#[derive(Debug, PartialEq, Eq)]
pub enum Inbound {
    Message(Event),
    Challenge(String),
    Ignored,
}

/// Adapters validate the original input before emitting an event.
pub trait Source {
    type Input<'a>;
    type Error;
    fn receive(&self, input: Self::Input<'_>) -> Result<Inbound, Self::Error>;
}

/// Constructed by the trusted routing host using the original event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reply {
    pub id: String,
    pub connection: String,
    pub address: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Sent(String),
    /// No external side effect took place. Retrying is safe.
    Retryable,
    /// The request might have been accepted. Reconcile before retrying.
    Unknown,
    Rejected,
}

pub trait Sender {
    fn send(&self, reply: &Reply) -> impl std::future::Future<Output = Outcome> + Send;
}

/// A read capability, separate from address matching, delivery and reply.
/// Implementations bind credentials and the allowed resource outside the model.
/// Pages contain untrusted reference material, never additional triggers.
pub trait ThreadReader {
    type Error;
    fn read_thread(
        &self,
        event: &Event,
        page: Option<u32>,
    ) -> impl std::future::Future<Output = Result<ThreadPage, Self::Error>> + Send;
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ThreadPage {
    pub resource: String,
    pub kind: String,
    pub url: String,
    pub title: String,
    pub state: String,
    pub topic: ThreadMessage,
    pub messages: Vec<ThreadMessage>,
    pub page: u32,
    pub previous: Option<u32>,
    pub next: Option<u32>,
    /// An optional part (e.g. discussion) could not be read.
    pub warning: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ThreadMessage {
    pub id: String,
    pub author: String,
    pub text: String,
    pub truncated: bool,
    pub location: Option<String>,
}
