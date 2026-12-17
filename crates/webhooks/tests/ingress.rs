use aes::cipher::{BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use threadport::{Inbound, Source};
use threadport_webhooks::{Error, feishu, github};

fn github(kind: &str, v: Value) -> Inbound {
    let source = github::Github::new("work".into(), "secret".into(), "helper".into(), 7).unwrap();
    let body = serde_json::to_vec(&v).unwrap();
    let mut mac = Hmac::<Sha256>::new_from_slice(b"secret").unwrap();
    mac.update(&body);
    let sig = format!("sha256={}", hex::encode(mac.finalize().into_bytes()));
    source
        .receive(github::Request {
            signature: &sig,
            event: kind,
            body: &body,
        })
        .unwrap()
}
#[test]
fn github_verifies_original_bytes_before_decoding() {
    let source = github::Github::new("work".into(), "secret".into(), "helper".into(), 7).unwrap();
    assert_eq!(
        source.receive(github::Request {
            signature: "sha256=00",
            event: "ping",
            body: b"invalid"
        }),
        Err(Error::Unauthorized)
    );
}
#[test]
fn github_nested_thread_uses_root_and_stable_sender() {
    let mut v = json!({"action":"created","repository":{"id":42,"full_name":"org/app"},"sender":{"id":8,"type":"User"},
        "pull_request":{"number":32},"comment":{"id":55,"in_reply_to_id":23,"user":{"id":8},"body":"@Helper: review"}});
    let Inbound::Message(e) = github("pull_request_review_comment", v.clone()) else {
        panic!()
    };
    assert_eq!(e.path, ["42", "32", "23"]);
    assert_eq!(e.actor, "8");
    assert!(e.addressed);
    v["comment"]["body"] = json!("> @helper question");
    let Inbound::Message(e) = github("pull_request_review_comment", v.clone()) else {
        panic!()
    };
    assert!(!e.addressed);
    v["action"] = json!("edited");
    assert_eq!(github("pull_request_review_comment", v), Inbound::Ignored);
}
#[test]
fn github_opened_and_comment_events_do_not_collide() {
    let v = json!({"action":"opened","repository":{"id":9,"full_name":"org/app"},"sender":{"id":8,"type":"User"},
        "issue":{"number":1,"id":13,"user":{"id":8},"body":"@helper hello"}});
    let Inbound::Message(issue) = github("issues", v.clone()) else {
        panic!()
    };
    let mut comment = v.clone();
    comment["action"] = json!("created");
    comment["comment"] = v["issue"].clone();
    let Inbound::Message(c) = github("issue_comment", comment) else {
        panic!()
    };
    assert_ne!(issue.id, c.id);
    assert_eq!(issue.path, c.path);
}

fn feishu(v: Value, now: i64, signed: bool) -> Result<Inbound, Error> {
    let f = feishu::Feishu::new(
        "chat".into(),
        "app".into(),
        "tenant".into(),
        "bot".into(),
        "secret".into(),
        "token".into(),
    )?;
    let mut buf = serde_json::to_vec(&v).unwrap();
    let len = buf.len();
    buf.resize(len + 16, 0);
    let mut iv = vec![2u8; 16];
    let key = Sha256::digest(b"secret");
    let cipher = cbc::Encryptor::<aes::Aes256>::new_from_slices(&key, &iv).unwrap();
    iv.extend_from_slice(cipher.encrypt_padded_mut::<Pkcs7>(&mut buf, len).unwrap());
    let body = serde_json::to_vec(&json!({"encrypt":STANDARD.encode(iv)})).unwrap();
    let sig = hex::encode(
        Sha256::new()
            .chain_update(b"1000noncesecret")
            .chain_update(&body)
            .finalize(),
    );
    f.receive(feishu::Request {
        timestamp: "1000",
        nonce: "nonce",
        body: &body,
        signature: if signed { &sig } else { "" },
        now,
    })
}
fn message() -> Value {
    json!({"schema":"2.0","header":{"token":"token","event_type":"im.message.receive_v1","app_id":"app","tenant_key":"tenant"},
        "event":{"sender":{"sender_type":"user","sender_id":{"open_id":"ou_member"}},
        "message":{"message_id":"om_2","root_id":"om_1","chat_id":"chat","message_type":"text","chat_type":"group",
        "mentions":[{"id":{"open_id":"bot"}}],"content":"{\"text\":\"hello\"}"}}})
}
#[test]
fn encrypted_challenge_cannot_create_work() {
    assert_eq!(
        feishu(
            json!({"type":"url_verification","challenge":"proof","token":"token"}),
            1000,
            false
        ),
        Ok(Inbound::Challenge("proof".into()))
    );
    assert_eq!(feishu(message(), 1000, false), Err(Error::Unauthorized));
    assert_eq!(feishu(message(), 1400, true), Err(Error::Unauthorized));
    let mut v = message();
    v["header"]["tenant_key"] = json!("other");
    assert_eq!(feishu(v, 1000, true), Err(Error::Unauthorized));
}
#[test]
fn feishu_binds_by_topic_replies_by_message() {
    let Inbound::Message(e) = feishu(message(), 1000, true).unwrap() else {
        panic!()
    };
    assert_eq!(e.path, ["chat", "om_1"]);
    assert_eq!(e.reply_to.as_deref(), Some("om_2"));
    assert!(e.addressed);
    let mut v = message();
    v["event"]["message"]["mentions"][0]["id"]["open_id"] = json!("other");
    let Inbound::Message(e) = feishu(v, 1000, true).unwrap() else {
        panic!()
    };
    assert!(!e.addressed);
}
