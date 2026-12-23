use threadport::*;
use threadport_sqlite::{Error, Store};
fn rule(chat: &str, target: &str) -> Binding {
    Binding {
        id: chat.into(),
        connection: "team".into(),
        path: vec![chat.into()],
        target: target.into(),
        actors: vec!["user".into()],
        require_addressed: true,
        reply: true,
        enabled: true,
    }
}
fn message(chat: &str, id: &str) -> Event {
    Event {
        connection: "team".into(),
        id: id.into(),
        actor: "user".into(),
        path: vec![chat.into(), "topic".into()],
        addressed: true,
        from_self: false,
        text: "hello".into(),
        reply_to: Some(format!("{chat}/{id}")),
    }
}
fn db() -> Store {
    let mut s = Store::open(":memory:").unwrap();
    s.configure(&[rule("a", "one"), rule("b", "two")]).unwrap();
    s
}
#[test]
fn leases_fence_stale_workers_and_serialize_each_target() {
    let mut s = db();
    for (chat, id) in [("a", "1"), ("a", "2"), ("b", "3")] {
        s.ingest(&message(chat, id)).unwrap();
    }
    let w = s.claim(0, 10).unwrap().unwrap();
    assert_eq!(w.event.id, "1");
    assert!(w.event.reply_to.is_none());
    let parallel = s.claim(1, 10).unwrap().unwrap();
    assert_eq!(parallel.event.id, "3");
    s.renew(&parallel, 5, 20).unwrap();
    assert!(s.claim(9, 5).unwrap().is_none());
    let fresh = s.claim(10, 5).unwrap().unwrap();
    assert_eq!(fresh.id, w.id);
    assert_eq!(fresh.attempt, 2);
    assert!(matches!(
        s.complete(&w, 11, "stale", None),
        Err(Error::Stale)
    ));
    s.retry(&fresh, 11, 3).unwrap();
    assert!(s.claim(13, 10).unwrap().is_none());
    let retry = s.claim(14, 5).unwrap().unwrap();
    s.fail(&retry, 15).unwrap();
    assert_eq!(s.claim(16, 2).unwrap().unwrap().event.id, "2");
}
#[test]
fn restart_recovers_receipts_and_never_resends_uncertain_posts() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("queue.sqlite");
    let e = message("a", "1");
    let mut s = Store::open(&path).unwrap();
    s.configure(&[rule("a", "one")]).unwrap();
    let admitted = s.ingest(&e).unwrap();
    let w = s.claim(1, 5).unwrap().unwrap();
    drop(s);
    let mut s = Store::open(&path).unwrap();
    let dup = s.ingest(&e).unwrap();
    assert!(dup.duplicate);
    assert_eq!(dup.id, admitted.id);
    let recovered = s.claim(8, 5).unwrap().unwrap();
    assert_eq!(recovered.id, w.id);
    let out = s
        .complete(&recovered, 9, "turn", Some("done"))
        .unwrap()
        .unwrap();
    let d = s.claim_send("team", 10, 5).unwrap().unwrap();
    assert_eq!(d.reply.id, out);
    drop(s);
    let mut s = Store::open(path).unwrap();
    assert_eq!(
        s.delivery_status(&w.id).unwrap().receipt.as_deref(),
        Some("turn")
    );
    assert!(s.claim_send("team", 19, 5).unwrap().is_none());
    assert_eq!(s.unknown_sends().unwrap(), vec![out.clone()]);
    s.reconcile(&out, Outcome::Sent("verified".into()), 20, 0)
        .unwrap();
    assert!(matches!(
        s.settle(&d, Outcome::Retryable, 20, 1),
        Err(Error::Stale)
    ));
    assert_eq!(s.send_status(&out).unwrap().state, "sent");
}
#[test]
fn reply_routes_are_frozen_and_reports_idempotent() {
    let mut s = db();
    s.configure(&[rule("a", "shared"), rule("b", "shared")])
        .unwrap();
    let a = s.ingest(&message("a", "1")).unwrap();
    let b = s.ingest(&message("b", "2")).unwrap();
    for t in 1..3 {
        let w = s.claim(t, 10).unwrap().unwrap();
        s.complete(&w, t, "accepted", None).unwrap();
    }
    let out = s.report(&b.id, "final", "ok").unwrap();
    assert_eq!(out, s.report(&b.id, "final", "ok").unwrap());
    assert!(s.report(&b.id, "final", "changed").is_err());
    s.report(&a.id, "final", "done").unwrap();
    assert!(s.claim_send("other", 4, 5).unwrap().is_none());
    let reply = s.claim_send("team", 4, 5).unwrap().unwrap();
    assert_eq!(reply.reply.address, "b/2");
    s.settle(&reply, Outcome::Retryable, 5, 10).unwrap();
    let first = s.claim_send("team", 6, 5).unwrap().unwrap();
    assert_eq!(first.reply.address, "a/1");
    s.settle(&first, Outcome::Sent("ok".into()), 6, 0).unwrap();
    assert_eq!(s.claim_send("team", 15, 5).unwrap().unwrap().reply.id, out);
}
#[test]
fn narrow_override_permanently_revokes_old_work_and_replies() {
    let mut s = db();
    s.ingest(&message("a", "1")).unwrap();
    let w = s.claim(0, 10).unwrap().unwrap();
    let out = s
        .complete(&w, 1, "accepted", Some("done"))
        .unwrap()
        .unwrap();
    assert!(s.delivered_event("other", &w.id).unwrap().is_none());
    let delivered = s.delivered_event(&w.target, &w.id).unwrap().unwrap();
    assert_eq!(delivered, w.event);
    assert!(delivered.reply_to.is_none());
    s.ingest(&message("a", "2")).unwrap();
    let waiting = s.claim(2, 10).unwrap().unwrap();
    let mut child = rule("a", "child");
    child.path.push("topic".into());
    child.id = "child".into();
    s.configure(&[rule("a", "one"), child]).unwrap();
    s.configure(&[rule("a", "one")]).unwrap();
    assert!(s.send_status(&out).unwrap().revoked);
    assert!(s.delivered_event(&w.target, &w.id).unwrap().is_none());
    assert!(s.claim_send("team", 4, 1).unwrap().is_none());
    assert!(matches!(
        s.report(&w.id, "another", "hi"),
        Err(Error::ReplyDenied)
    ));
    assert!(matches!(
        s.complete(&waiting, 4, "late", None),
        Err(Error::Stale)
    ));
    assert!(s.ingest(&message("a", "2")).unwrap().duplicate);
}
#[test]
fn denial_survives_rebind_and_input_only_cannot_reply() {
    let mut s = db();
    let e = message("c", "1");
    assert_eq!(s.ingest(&e).unwrap().denial, Some(Rejection::Unmatched));
    let mut b = rule("c", "one");
    b.reply = false;
    s.configure(&[b]).unwrap();
    assert_eq!(s.ingest(&e).unwrap().denial, Some(Rejection::Unmatched));
    s.ingest(&message("c", "2")).unwrap();
    let w = s.claim(0, 5).unwrap().unwrap();
    assert!(matches!(
        s.complete(&w, 1, "no", Some("bad")),
        Err(Error::ReplyDenied)
    ));
    s.complete(&w, 1, "ok", None).unwrap();
    assert!(matches!(
        s.report(&w.id, "later", "bad"),
        Err(Error::ReplyDenied)
    ));
}

#[test]
fn parallel_connections_share_one_admission_and_one_lease() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("queue.sqlite");
    let mut owner = Store::open(&path).unwrap();
    owner.configure(&[rule("a", "one")]).unwrap();
    let mut other = Store::open(path).unwrap();
    let barrier = std::sync::Barrier::new(2);
    let run = |s: &mut Store| {
        barrier.wait();
        let entry = s.ingest(&message("a", "same")).unwrap();
        (entry, s.claim(0, 10).unwrap().is_some())
    };
    std::thread::scope(|scope| {
        let handle = scope.spawn(|| run(&mut other));
        let (a, claimed) = run(&mut owner);
        let (b, second) = handle.join().unwrap();
        assert_eq!(a.id, b.id);
        assert_ne!(a.duplicate, b.duplicate);
        assert_ne!(claimed, second);
    });
}

#[test]
fn mention_changes_filter_new_and_pending_messages_without_revoking_accepted_work() {
    let mut s = db();
    let mut a = rule("a", "one");
    a.require_addressed = false;
    s.configure(&[a.clone()]).unwrap();
    let followup = |id| Event {
        addressed: false,
        ..message("a", id)
    };
    let accepted = s.ingest(&followup("accepted")).unwrap();
    let w = s.claim(0, 5).unwrap().unwrap();
    s.complete(&w, 1, "turn", None).unwrap();
    let pending = s.ingest(&followup("pending")).unwrap();
    a.require_addressed = true;
    s.configure(&[a.clone()]).unwrap();
    assert!(s.delivery_status(&pending.id).unwrap().revoked);
    assert_eq!(
        s.ingest(&followup("next")).unwrap().denial,
        Some(Rejection::NotAddressed)
    );
    // Re-evaluating scope on an unrelated edit must not revoke this thread.
    s.configure(&[a.clone(), rule("b", "two")]).unwrap();
    assert!(s.delivered_event("one", &accepted.id).unwrap().is_some());
    s.report(&accepted.id, "result", "ready").unwrap();
    a.actors = vec!["someone-else".into()];
    s.configure(&[a]).unwrap();
    assert!(s.delivery_status(&accepted.id).unwrap().revoked);
    assert!(s.claim_send("team", 2, 5).unwrap().is_none());
}

#[test]
fn reply_opt_out_keeps_input_but_never_replays_queued_or_uncertain_replies() {
    let mut s = db();
    let mut a = rule("a", "one");
    let first = s.ingest(&message("a", "first")).unwrap();
    let w = s.claim(0, 5).unwrap().unwrap();
    s.complete(&w, 1, "turn", Some("hello")).unwrap();
    let sending = s.claim_send("team", 2, 5).unwrap().unwrap();
    let queued = s.report(&first.id, "next", "done").unwrap();
    let pending = s.ingest(&message("a", "waiting")).unwrap();
    a.reply = false;
    s.configure(&[a.clone()]).unwrap();
    assert!(s.delivered_event("one", &first.id).unwrap().is_some());
    assert!(!s.can_reply(&first.id).unwrap());
    assert!(s.send_status(&queued).unwrap().revoked);
    assert!(matches!(
        s.report(&first.id, "late", "no"),
        Err(Error::ReplyDenied)
    ));
    s.settle(&sending, Outcome::Unknown, 3, 0).unwrap();
    let w = s.claim(3, 5).unwrap().unwrap();
    assert_eq!(w.id, pending.id);
    assert!(!w.can_reply);
    s.complete(&w, 4, "received", None).unwrap();
    let muted = s
        .ingest(&Event {
            reply_to: None,
            ..message("a", "muted")
        })
        .unwrap();
    a.reply = true;
    s.configure(&[a]).unwrap();
    s.reconcile(&sending.reply.id, Outcome::Retryable, 5, 1)
        .unwrap();
    assert!(s.claim_send("team", 7, 5).unwrap().is_none());
    assert!(!s.can_reply(&first.id).unwrap());
    assert!(!s.can_reply(&pending.id).unwrap());
    let w = s.claim(7, 5).unwrap().unwrap();
    assert_eq!(w.id, muted.id);
    assert!(!w.can_reply);
    s.complete(&w, 8, "received", None).unwrap();
    s.ingest(&message("a", "fresh")).unwrap();
    let w = s.claim(9, 5).unwrap().unwrap();
    s.complete(&w, 10, "turn", Some("fresh")).unwrap();
    assert_eq!(
        s.claim_send("team", 11, 5).unwrap().unwrap().reply.text,
        "fresh"
    );
}
