//! A local, synchronous durable queue. Use a blocking worker in async hosts.
//! Transactions never span network calls. Times are Unix seconds supplied by the host.
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use std::{collections::HashMap, path::Path, time::Duration};
use thiserror::Error;
use threadport::{Binding, Event, Outcome, Rejection, Reply, route};
use uuid::Uuid;

#[derive(Error, Debug)]
pub enum Error {
    #[error(transparent)]
    Database(#[from] rusqlite::Error),
    #[error(transparent)]
    Encoding(#[from] serde_json::Error),
    #[error(transparent)]
    Policy(#[from] Rejection),
    #[error("invalid argument or conflicting identifier")]
    Invalid,
    #[error("lease expired, revoked or superseded")]
    Stale,
    #[error("delivery is not complete or replies are not allowed")]
    ReplyDenied,
}
pub type Result<T> = std::result::Result<T, Error>;
fn uid() -> String {
    Uuid::new_v4().to_string()
}
fn deadline(now: i64, seconds: i64) -> Result<i64> {
    if seconds <= 0 || now < 0 {
        return Err(Error::Invalid);
    }
    now.checked_add(seconds).ok_or(Error::Invalid)
}

pub struct Store(Connection);

#[derive(Debug, PartialEq, Eq)]
pub struct Admission {
    pub id: String,
    pub duplicate: bool,
    pub denial: Option<Rejection>,
}

/// A stable delivery ID is also the downstream idempotency key.
#[derive(Debug)]
pub struct Work {
    pub id: String,
    pub target: String,
    pub binding: String,
    pub event: Event,
    pub can_reply: bool,
    pub attempt: u32,
    token: String,
}

#[derive(Debug)]
pub struct Dispatch {
    pub reply: Reply,
    pub attempt: u32,
    token: String,
}

#[derive(Debug)]
pub struct Status {
    pub state: String,
    pub revoked: bool,
    pub receipt: Option<String>,
    pub attempts: u32,
}

fn rules(db: &Connection, connection: Option<&str>) -> Result<Vec<Binding>> {
    let mut stmt =
        db.prepare("SELECT body FROM bindings WHERE (?1 IS NULL OR connection=?1) ORDER BY id")?;
    stmt.query_map([connection], |r| r.get::<_, String>(0))?
        .map(|row| Ok(serde_json::from_str(&row?)?))
        .collect()
}

// Only these two preferences can change without invalidating the original
// authorization. Compare all other fields, including future additions.
fn access_only(mut rule: Binding) -> Binding {
    rule.require_addressed = false;
    rule.reply = false;
    rule
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_secs(5))?;
        db.execute_batch(
            "PRAGMA foreign_keys=ON; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;",
        )?;
        db.execute_batch(include_str!("schema.sql"))?;
        Ok(Self(db))
    }
    fn tx(&mut self) -> Result<Transaction<'_>> {
        Ok(self
            .0
            .transaction_with_behavior(TransactionBehavior::Immediate)?)
    }
    pub fn bindings(&self) -> Result<Vec<Binding>> {
        rules(&self.0, None)
    }

    /// Replace the complete configuration for this database. Re-applying the
    /// same configuration leaves live work intact. Use a single config writer.
    /// Accepted deliveries survive changes to mention and reply preferences.
    /// Reply permission can only be reduced for an existing delivery.
    pub fn configure(&mut self, bindings: &[Binding]) -> Result<()> {
        let mut ids = HashMap::new();
        let mut scopes = std::collections::HashSet::new();
        for b in bindings {
            b.validate()?;
            if b.target.trim().is_empty()
                || ids.insert(&b.id, b).is_some()
                || !scopes.insert((&b.connection, &b.path))
            {
                return Err(Error::Invalid);
            }
        }
        let tx = self.tx()?;
        let previous = rules(&tx, None)?;
        let old: HashMap<_, _> = previous.iter().map(|b| (&b.id, b)).collect();
        if ids == old {
            return Ok(());
        }
        for rule in bindings {
            if !rule.reply && old.get(&rule.id).is_some_and(|b| b.reply) {
                tx.execute(
                    "UPDATE inbox SET can_reply=0 WHERE binding=? AND can_reply=1",
                    [&rule.id],
                )?;
            }
        }
        let access: Vec<_> = bindings.iter().cloned().map(access_only).collect();
        let prior: HashMap<_, _> = previous
            .into_iter()
            .map(|rule| (rule.id.clone(), access_only(rule)))
            .collect();
        // A new narrow override must still shadow older wide grants.
        {
            let mut select = tx.prepare(
                "SELECT id,binding,event,state='done' FROM inbox WHERE revoked=0 AND state!='denied'",
            )?;
            let mut rows = select.query([])?;
            let mut revoke = Vec::new();
            while let Some(row) = rows.next()? {
                let id: String = row.get(1)?;
                let event: Event = serde_json::from_str(&row.get::<_, String>(2)?)?;
                let accepted: bool = row.get(3)?;
                let same_access =
                    route(&event, &access).is_ok_and(|rule| prior.get(&id) == Some(rule));
                let needs_mention = !accepted && ids.get(&id).is_some_and(|b| b.require_addressed);
                if !same_access || (needs_mention && !event.addressed) {
                    revoke.push(row.get::<_, String>(0)?);
                }
            }
            for id in revoke {
                tx.execute("UPDATE inbox SET revoked=1 WHERE id=?", [id])?;
            }
        }
        tx.execute("DELETE FROM bindings", [])?;
        for b in bindings {
            tx.execute(
                "INSERT INTO bindings(id,connection,body) VALUES(?,?,?)",
                params![b.id, b.connection, serde_json::to_string(b)?],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// ACK the platform only after this returns successfully, including denials.
    pub fn ingest(&mut self, event: &Event) -> Result<Admission> {
        event.validate()?;
        let tx = self.tx()?;
        let seen: Option<(String, Option<String>)> = tx
            .query_row(
                "SELECT id,denial FROM inbox WHERE connection=? AND event_id=?",
                params![event.connection, event.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((id, reason)) = seen {
            return Ok(Admission {
                id,
                duplicate: true,
                denial: reason.map(|s| serde_json::from_str(&s)).transpose()?,
            });
        }
        let id = uid();
        let denial = match route(event, &rules(&tx, Some(&event.connection))?) {
            Ok(rule) => {
                tx.execute(
                    "INSERT INTO inbox(id,connection,event_id,event,binding,target,can_reply,state)
                    VALUES(?,?,?,?,?,?,?,'ready')",
                    params![
                        id,
                        event.connection,
                        event.id,
                        serde_json::to_string(event)?,
                        rule.id,
                        rule.target,
                        rule.reply
                    ],
                )?;
                None
            }
            Err(reason) => {
                let sql = "INSERT INTO inbox(id,connection,event_id,denial,state) VALUES(?,?,?,?,'denied')";
                tx.execute(
                    sql,
                    params![
                        id,
                        event.connection,
                        event.id,
                        serde_json::to_string(&reason)?
                    ],
                )?;
                Some(reason)
            }
        };
        tx.commit()?;
        Ok(Admission {
            id,
            duplicate: false,
            denial,
        })
    }

    /// FIFO per target. A leased or delayed head never blocks other targets.
    pub fn claim(&mut self, now: i64, lease: i64) -> Result<Option<Work>> {
        let until = deadline(now, lease)?;
        let tx = self.tx()?;
        let token = uid();
        let sql = "UPDATE inbox SET state='leased',token=?1,due=?2,attempts=attempts+1
          WHERE seq=(SELECT a.seq FROM inbox a WHERE a.revoked=0 AND a.state IN ('ready','leased') AND a.due<=?3
            AND NOT EXISTS (SELECT 1 FROM inbox b WHERE b.target=a.target AND b.seq<a.seq
              AND b.revoked=0 AND b.state IN ('ready','leased'))
            ORDER BY a.seq LIMIT 1)
          RETURNING id,target,binding,event,can_reply,attempts";
        let row = tx
            .query_row(sql, params![token, until, now], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get::<_, String>(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })
            .optional()?;
        let Some((id, target, binding, raw, can_reply, attempt)) = row else {
            return Ok(None);
        };
        let mut event: Event = serde_json::from_str(&raw)?;
        event.reply_to = None;
        tx.commit()?;
        Ok(Some(Work {
            id,
            target,
            binding,
            event,
            can_reply,
            attempt,
            token,
        }))
    }

    pub fn renew(&mut self, work: &Work, now: i64, lease: i64) -> Result<()> {
        self.finish_work(work, now, "leased", deadline(now, lease)?)
    }
    pub fn retry(&mut self, work: &Work, now: i64, delay: i64) -> Result<()> {
        self.finish_work(work, now, "ready", deadline(now, delay)?)
    }
    pub fn fail(&mut self, work: &Work, now: i64) -> Result<()> {
        self.finish_work(work, now, "failed", 0)
    }
    fn finish_work(&mut self, work: &Work, now: i64, state: &str, due: i64) -> Result<()> {
        let count = self.0.execute(
            "UPDATE inbox SET state=?1,due=?2 WHERE id=?3 AND token=?4
            AND state='leased' AND revoked=0 AND due>?5",
            params![state, due, work.id, work.token, now],
        )?;
        if count == 0 {
            return Err(Error::Stale);
        }
        Ok(())
    }

    /// Persist consumer acceptance and an optional immediate reply atomically.
    pub fn complete(
        &mut self,
        work: &Work,
        now: i64,
        receipt: &str,
        reply: Option<&str>,
    ) -> Result<Option<String>> {
        if receipt.trim().is_empty() {
            return Err(Error::Invalid);
        }
        let tx = self.tx()?;
        let count = tx.execute(
            "UPDATE inbox SET state='done',receipt=?1,token=NULL WHERE id=?2 AND token=?3
            AND state='leased' AND revoked=0 AND due>?4",
            params![receipt, work.id, work.token, now],
        )?;
        if count == 0 {
            return Err(Error::Stale);
        }
        let outbound = reply
            .map(|text| enqueue(&tx, &work.id, "initial", text))
            .transpose()?;
        tx.commit()?;
        Ok(outbound)
    }

    /// For delayed reports after the consumer has accepted the delivery.
    pub fn report(&mut self, delivery: &str, report: &str, text: &str) -> Result<String> {
        let tx = self.tx()?;
        let id = enqueue(&tx, delivery, report, text)?;
        tx.commit()?;
        Ok(id)
    }

    /// Resolve only completed, still-authorized input for its original consumer.
    /// Keep routing capabilities private, just as for claim().
    pub fn delivered_event(&self, target: &str, id: &str) -> Result<Option<Event>> {
        let raw: Option<String> = self
            .0
            .query_row(
                "SELECT event FROM inbox WHERE id=? AND target=? AND state='done' AND revoked=0",
                params![id, target],
                |row| row.get(0),
            )
            .optional()?;
        raw.map(|text| {
            let mut event: Event = serde_json::from_str(&text)?;
            event.reply_to = None;
            Ok(event)
        })
        .transpose()
    }

    pub fn delivery_status(&self, id: &str) -> Result<Status> {
        status(
            &self.0,
            "SELECT state,revoked,receipt,attempts FROM inbox WHERE id=?",
            id,
        )
    }
    /// Current permission to post a delayed reply, independent of read access.
    pub fn can_reply(&self, delivery: &str) -> Result<bool> {
        can_reply(&self.0, delivery)
    }
    pub fn send_status(&self, id: &str) -> Result<Status> {
        status(
            &self.0,
            "SELECT o.state,(i.revoked OR NOT i.can_reply),o.receipt,o.attempts FROM outbox o
            JOIN inbox i ON i.id=o.delivery WHERE o.id=?",
            id,
        )
    }
    /// Recover interrupted sends conservatively. The provider may have accepted
    /// a request whose response was lost. An operator can reconcile by ID.
    pub fn recover_sends(&mut self, now: i64) -> Result<usize> {
        Ok(self.0.execute(
            "UPDATE outbox SET state='unknown' WHERE state='sending' AND due<=?",
            [now],
        )?)
    }
    pub fn unknown_sends(&self) -> Result<Vec<String>> {
        let mut stmt = self
            .0
            .prepare("SELECT id FROM outbox WHERE state='unknown' ORDER BY seq")?;
        Ok(stmt
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn claim_send(
        &mut self,
        connection: &str,
        now: i64,
        lease: i64,
    ) -> Result<Option<Dispatch>> {
        let until = deadline(now, lease)?;
        self.recover_sends(now)?;
        let tx = self.tx()?;
        let token = uid();
        let row = tx
            .query_row(
                "UPDATE outbox SET state='sending',token=?1,due=?2,attempts=attempts+1
            WHERE seq=(SELECT o.seq FROM outbox o JOIN inbox i ON i.id=o.delivery
              WHERE i.connection=?3 AND i.revoked=0 AND i.can_reply=1 AND o.state='ready' AND o.due<=?4
              AND NOT EXISTS (SELECT 1 FROM outbox p WHERE p.delivery=o.delivery AND p.seq<o.seq
                AND p.state IN ('ready','sending','unknown')) ORDER BY o.seq LIMIT 1)
            RETURNING id,body,attempts,delivery",
                params![token, until, connection, now],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get::<_, String>(3)?)),
            )
            .optional()?;
        let Some((id, text, attempt, delivery)) = row else {
            return Ok(None);
        };
        let raw: String = tx.query_row("SELECT event FROM inbox WHERE id=?", [delivery], |r| {
            r.get(0)
        })?;
        let event: Event = serde_json::from_str(&raw)?;
        let address = event.reply_to.ok_or(Error::ReplyDenied)?;
        tx.commit()?;
        Ok(Some(Dispatch {
            reply: Reply {
                id,
                connection: event.connection,
                address,
                text,
            },
            attempt,
            token,
        }))
    }

    pub fn settle(
        &mut self,
        dispatch: &Dispatch,
        outcome: Outcome,
        now: i64,
        retry_delay: i64,
    ) -> Result<()> {
        self.record(
            &dispatch.reply.id,
            Some(&dispatch.token),
            outcome,
            now,
            retry_delay,
        )
    }

    /// Retryable is an explicit assertion that the original send did not land.
    pub fn reconcile(
        &mut self,
        id: &str,
        outcome: Outcome,
        now: i64,
        retry_delay: i64,
    ) -> Result<()> {
        self.record(id, None, outcome, now, retry_delay)
    }
    fn record(
        &mut self,
        id: &str,
        token: Option<&str>,
        outcome: Outcome,
        now: i64,
        delay: i64,
    ) -> Result<()> {
        let (state, receipt, due) = match outcome {
            Outcome::Sent(r) => ("sent", Some(r), 0),
            Outcome::Unknown => ("unknown", None, 0),
            Outcome::Rejected => ("failed", None, 0),
            Outcome::Retryable => ("ready", None, deadline(now, delay)?),
        };
        let changed = self.0.execute(
            "UPDATE outbox SET state=?1,receipt=?2,due=?3,token=NULL
            WHERE id=?4 AND ((?5 IS NULL AND state='unknown') OR (?5=token AND state='sending'))",
            params![state, receipt, due, id, token],
        )?;
        if changed == 0 {
            return Err(Error::Stale);
        }
        Ok(())
    }
}

fn status(db: &Connection, sql: &str, id: &str) -> Result<Status> {
    Ok(db.query_row(sql, [id], |r| {
        Ok(Status {
            state: r.get(0)?,
            revoked: r.get(1)?,
            receipt: r.get(2)?,
            attempts: r.get(3)?,
        })
    })?)
}

fn can_reply(db: &Connection, delivery: &str) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM inbox WHERE id=? AND state='done'
        AND revoked=0 AND can_reply=1)",
        [delivery],
        |r| r.get(0),
    )?)
}

fn enqueue(tx: &Transaction<'_>, delivery: &str, report: &str, text: &str) -> Result<String> {
    if report.trim().is_empty() || text.trim().is_empty() {
        return Err(Error::Invalid);
    }
    if !can_reply(tx, delivery)? {
        return Err(Error::ReplyDenied);
    }
    let id = uid();
    let (actual, same): (String, bool) = tx.query_row(
        "INSERT INTO outbox(id,delivery,report,body,state)
        VALUES(?1,?2,?3,?4,'ready') ON CONFLICT(delivery,report) DO UPDATE SET id=id
        RETURNING id,body=?4",
        params![id, delivery, report, text],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if !same {
        return Err(Error::Invalid);
    }
    Ok(actual)
}
