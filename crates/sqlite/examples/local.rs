//! A host can implement its own source and target without an HTTP server.
use threadport::{Binding, Event, Inbound, Outcome, Source};
use threadport_sqlite::{Result, Store};

struct Forum;
struct VerifiedPost<'a> {
    author: &'a str,
    post: &'a str,
    body: &'a str,
}
impl Source for Forum {
    type Input<'a> = VerifiedPost<'a>;
    type Error = std::convert::Infallible;
    fn receive(&self, p: VerifiedPost<'_>) -> std::result::Result<Inbound, Self::Error> {
        Ok(Inbound::Message(Event {
            connection: "forum:team".into(),
            id: p.post.into(),
            path: vec!["support".into()],
            actor: p.author.into(),
            addressed: false,
            from_self: p.author == "bot",
            text: p.body.into(),
            reply_to: Some(p.post.into()),
        }))
    }
}

fn main() -> Result<()> {
    let mut db = Store::open(":memory:")?;
    db.configure(&[Binding {
        id: "triage".into(),
        connection: "forum:team".into(),
        path: vec!["support".into()],
        actors: vec!["member".into()],
        target: "queue:triage".into(),
        enabled: true,
        require_addressed: false,
        reply: true,
    }])?;
    let input = Forum
        .receive(VerifiedPost {
            author: "member",
            post: "post-7",
            body: "Check the release",
        })
        .unwrap();
    let Inbound::Message(event) = input else {
        unreachable!()
    };
    let first = db.ingest(&event)?;
    assert!(db.ingest(&event)?.duplicate);
    let work = db.claim(100, 30)?.unwrap();
    println!(
        "Deliver to {} with idempotency key {}",
        work.target, work.id
    );
    // In a real host, submit to the consumer here and persist its receipt.
    db.complete(&work, 101, "task-9", None)?;
    db.report(&first.id, "final", "Release checked")?;
    let job = db.claim_send("forum:team", 200, 30)?.unwrap();
    println!("Reply to {} with {}", job.reply.address, job.reply.text);
    // Simulated provider response.
    db.settle(&job, Outcome::Sent("post-8".into()), 201, 0)?;
    assert_eq!(db.send_status(&job.reply.id)?.state, "sent");
    Ok(())
}
