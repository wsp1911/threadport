use threadport::*;
fn fixture() -> (Event, Binding<u32>) {
    (
        Event {
            connection: "work".into(),
            id: "comment:1".into(),
            actor: "42".into(),
            path: vec!["r".into(), "3".into(), "t".into()],
            addressed: true,
            from_self: false,
            text: "hi".into(),
            reply_to: Some("message".into()),
        },
        Binding {
            id: "default".into(),
            connection: "work".into(),
            path: vec!["r".into()],
            target: 7,
            actors: vec!["42".into()],
            enabled: true,
            require_addressed: true,
            reply: true,
        },
    )
}

#[test]
fn specificity_wins_before_policy_even_if_a_parent_is_ambiguous() {
    let (e, b) = fixture();
    let mut rules = [b.clone(), b.clone(), b];
    assert_eq!(route(&e, &rules), Err(Rejection::Conflict));
    rules[1].path.push("3".into());
    rules[1].target = 9;
    assert_eq!(route(&e, &rules).unwrap().target, 9);
    rules[1].enabled = false;
    assert_eq!(route(&e, &rules), Err(Rejection::Paused));
    rules[1].enabled = true;
    rules[1].actors.clear();
    assert_eq!(route(&e, &rules), Err(Rejection::Unauthorized));
}

#[test]
fn admits_input_only_and_isolates_connections() {
    let (mut e, b) = fixture();
    let mut rules = [b];
    e.from_self = true;
    assert_eq!(route(&e, &rules), Err(Rejection::SelfEvent));
    e.from_self = false;
    e.addressed = false;
    assert_eq!(route(&e, &rules), Err(Rejection::NotAddressed));
    e.addressed = true;
    e.reply_to = None;
    assert_eq!(route(&e, &rules), Err(Rejection::MissingReplyAddress));
    rules[0].reply = false;
    assert!(route(&e, &rules).is_ok());
    e.connection = "another".into();
    assert_eq!(route(&e, &rules), Err(Rejection::Unmatched));
}
