# Threadport

Threadport routes external messages to application-defined targets and sends replies back to the original discussion. Bind one repository to a project inbox, override an individual issue with a dedicated session, or use the routing library with your own event source.

The project consists of three Rust libraries and a reference HTTP host. It needs no agent runtime, LLM, cloud account or external queue.

| Package | Use it for |
| --- | --- |
| [threadport](crates/threadport/src/lib.rs) | Provider-neutral events, generic `Binding<T>`, routing and source/sender traits. Depends only on Serde and thiserror |
| [threadport-sqlite](crates/sqlite/src/lib.rs) | Durable admission, per-target queues, leases, reply authorization, delayed reports and reconciliation |
| [threadport-webhooks](crates/webhooks/src) | GitHub and Feishu webhooks, optional Feishu WebSocket and directory, HTTPS reply clients |
| [threadport-gateway](examples/gateway/src/main.rs) | A runnable loopback server forwarding approved events to your HTTP application |

## Try it locally

Use stable Rust with edition 2024 support and a C compiler for bundled SQLite. The smoke test also uses Python 3.9+. No real credentials or platform calls are needed.

```sh
cargo run --locked -p threadport-sqlite --example local
cargo build --locked -p threadport-gateway
python3 scripts/smoke.py
```

[The embedded example](crates/sqlite/examples/local.rs) implements a forum adapter, processes a post, deduplicates a retry and simulates an asynchronous reply. The [smoke test](scripts/smoke.py) runs the actual gateway, a local consumer and a temporary SQLite database. It exercises signed requests, rejection, routing, reply suppression and restart.

## Embed in a Rust project

Use only the packages you need. This example assumes sibling checkouts.

```toml
[dependencies]
threadport = { path = "../threadport/crates/threadport" }
threadport-sqlite = { path = "../threadport/crates/sqlite" }
threadport-webhooks = { path = "../threadport/crates/webhooks" }
```

1. Give each installation and tenant a stable, unique connection ID. Verify the platform request before building an `Event`. Implement `Source` for your own transport or call an existing adapter. Never deserialize arbitrary client JSON as a trusted event.
2. With pure routing, call `threadport::route(&event, &bindings)`. Your target can be a typed enum or an application ID. With SQLite, configure string targets and call `Store::ingest`. Acknowledge the platform after that transaction commits. A duplicate or denied input is a successful admission decision.
3. Call `claim(now, lease_seconds)`, deliver the input with `Work.id` as the downstream idempotency key and call `complete` with a durable consumer receipt. The original platform reply address stays in the store. Pass an optional immediate reply, or use `report(delivery_id, report_id, text)` later. Report IDs must be stable within the delivery. The ID `initial` is reserved for the immediate reply.
4. Use `claim_send(connection, now, lease_seconds)`, call the matching `Sender` and persist the outcome with `settle`. No transaction spans an HTTP call. Store operations are synchronous. The gateway moves them off async executor threads.

The consumer decides what a target means. A chat app can map a target to an existing session and a job runner can map it to an inbox. Authorize operations at the target independently. Shared targets share application context, even when return addresses are isolated.

## Run the gateway

[bindings.json](examples/gateway/bindings.json) shows two GitHub bindings. [feishu.json](examples/gateway/feishu.json) shows a Feishu binding. Combine the entries in a single JSON array to run both. Supply environment variables through your process manager or shell.

```sh
cargo run --locked -p threadport-gateway -- examples/gateway/bindings.json ./queue.sqlite
```

The host listens on `127.0.0.1:8787` by default. Set `PORT` to override it. For live delivery, put an HTTPS reverse proxy in front of the webhook paths. Preserve the original body bytes and signature headers. The example uses Axum's default body limit. Run one gateway per configuration and database. A restart loads the entire binding set. The host uses one connection per supported provider, named `github` and `feishu`. Library users can instantiate more. Use a new database when changing the account or tenant behind a gateway connection.

### HTTP consumer

Set `CONSUMER_URL` to a trusted HTTPS endpoint or loopback HTTP endpoint, and `CONSUMER_TOKEN` to a shared bearer secret. The gateway sends POST requests with `Authorization: Bearer …` and `Idempotency-Key: <delivery_id>`. The payload looks like this.

```json
{
  "delivery_id": "afc37bd5-cb75-4c9b-b6bb-d706fc32fd32",
  "binding": "review-42",
  "target": "session:review",
  "can_reply": false,
  "event": {
    "connection": "github", "id": "100:comment:7",
    "path": ["100", "42"], "actor": "123",
    "addressed": true, "from_self": false,
    "text": "@helper review", "reply_to": null
  }
}
```

Return 2xx with a JSON object such as `{"receipt":"turn-87","reply":"Accepted"}`. Persist the idempotency key and return the same receipt and optional reply for a retry. The gateway ignores replies on input-only bindings. The sample uses a 15 second consumer timeout, four workers and up to six attempts for transport failures, 408, 429 or 5xx. Long-running applications should acknowledge durable acceptance quickly. The embedded store supports delayed reports. This HTTP example only accepts the immediate response.

### Binding semantics

| Field | Meaning |
|---|---|
| `id` | Unique identifier for this rule |
| `connection` | Installation and tenant namespace |
| `path` | Nonempty array of exact address segments, broadest first |
| `target` | Application-owned queue key. Equal targets share FIFO submission order |
| `actors` | Explicit list of allowed platform IDs. An empty list denies everyone |
| `enabled` | A disabled rule still shadows wider rules |
| `require_addressed` | Require the provider's mention or direct-message signal |
| `reply` | Allow replies to the original message. No automatic mirroring of other activity |

The longest matching path wins before access checks. A denial never falls through to a wider binding. Duplicate scopes and IDs are rejected. Removing a rule exposes the parent scope to future events. Pause it instead to continue blocking that scope. Changing the destination, actors, enabled state or scope permanently revokes affected deliveries, including those shadowed by narrower overrides. Tightening `require_addressed` filters new and unaccepted messages without revoking completed deliveries. Disabling `reply` blocks new reports, queued replies and retries for existing deliveries. Re-enabling it grants replies only to new arrivals. Check `can_reply` before preparing a delayed report. Configuration changes cannot recall an already submitted external request.

### GitHub.com

Use `POST /hooks/github`. Supply `GITHUB_WEBHOOK_SECRET`, `GITHUB_BOT_LOGIN` (without @) and `GITHUB_BOT_ID` (numeric). Enable `GITHUB_REPLY_TOKEN` only when replies are enabled. It must be authorized for the relevant repositories and comment operations. The reply client checks the repository ID before posting and refuses redirects.

- Supported inputs include newly opened issues and PRs, new issue/PR comments, inline review comments and submitted reviews. Approvals and change requests can have empty bodies. A comment-only review needs text. Sender and author must match. Edits and bots are ignored.
- Paths are `["repository_id"]`, `["repository_id","number"]` or `["repository_id","number","root_review_comment_id"]`. Actors are numeric user IDs encoded as strings. Explicit addressing requires the first whitespace-delimited token to be `@login`, optionally followed by a comma or colon.
- The adapter validates [GitHub's webhook HMAC](https://docs.github.com/en/webhooks/using-webhooks/validating-webhook-deliveries) and distinguishes [ordinary comments](https://docs.github.com/en/rest/issues/comments) from [review threads](https://docs.github.com/en/rest/pulls/comments). Keep an operational process for missed webhook deliveries. The host does not poll repository history.

### Feishu

For an outbound connection enable the `feishu-ws` feature of
`threadport-webhooks` and create a `feishu::app::App` with the connection
name and self-built app credentials. Call `directory()` to identify the bot,
list internal `groups()` and look up `members(chat_id)`. Store the selected
tenant key and bot Open ID with the binding. Use `App::listen` with these
identities, a delivery callback and a connection state callback. Return
`true` after durable acceptance or intentional rejection, and `false` to
request redelivery. Dropping the future stops reconnects. `App::sender()`
supports replies and context reads. Use one listener per app and route to
multiple bindings in the host. Subscribe to `im.message.receive_v1` via
a long connection in Feishu. No public callback URL is needed.

The example gateway uses webhooks. Use `POST /hooks/feishu` with encrypted callbacks. Set `FEISHU_APP_ID`, `FEISHU_TENANT_KEY`, `FEISHU_BOT_OPEN_ID`, `FEISHU_ENCRYPT_KEY` and `FEISHU_VERIFICATION_TOKEN`. For replies set `FEISHU_APP_SECRET` for a self-built app. The example obtains a tenant token on each send.

- Subscribe to `im.message.receive_v1` schema 2.0. Only text from human users is handled. The adapter checks the signature, five-minute timestamp window, verification token, app and tenant. The encrypted URL challenge may use token verification alone and cannot produce an event. See [Feishu event verification and decryption](https://open.feishu.cn/document/server-docs/event-subscription-guide/event-subscription-configure-/encrypt-key-encryption-configuration-case).
- Paths use `["chat_id"]` or `["chat_id","root_message_id"]`. The root defaults to the message itself. Actors are user Open IDs. Direct chats and structured mentions of the bot count as addressed. Replies use the incoming message ID. See the [Feishu message model](https://open.feishu.cn/document/server-docs/im-v1/message/intro) and [message API](https://open.feishu.cn/document/uAjLw4CM/ukTMukTMukTM/reference/im-v1).

## Recovery and operating limits

- The queue uses one local SQLite file with WAL. Use a private directory with restricted permissions. Accepted text, receipts and reply addresses are stored in plaintext. Denied events retain the key and decision. There is no automatic retention policy. Protect backups and plan data retention before deployment.
- A stable `(connection, event ID)` identifies an admission, including denials. The adapter must distinguish revisions that require separate handling. Expired consumer leases are reclaimed with the same delivery ID. Use `renew` for slow consumers. A stale worker cannot settle a newer lease. Downstream idempotency is required, including after a crash.
- A reply whose send might have succeeded enters `unknown`. An expired sending lease also becomes unknown when recovered. Check `unknown_sends`, verify the provider receipt, then call `reconcile`. Choose `Retryable` only when it is known that nothing was posted. A later report on that delivery waits for reconciliation. Inspect `delivery_status` and `send_status` for independent execution and posting receipts.
- This release is a single-host foundation. It has no distributed ownership transfer, permission UI, attachment forwarding, automatic credential rotation or provider history recovery. Tests use fixtures and local HTTP servers. Live platform accounts are separate integration checks.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

### GitHub without a public callback

Use `threadport_webhooks::github::Api` with a credential supplied by your host.
Resolve `account()`, `repository("owner/name")` (also accepts GitHub URLs) and
`user("login")` when granting access. Store the numeric identities separately
from the labels. Reject unexpected changes before reusing a grant.

For each repository and each of `Stream::ALL`, persist a separate JSON
`Cursor::new(&repository, &account, stream, start_unix_seconds)` before polling.
Call `api.poll(connection, &account, &repository, &cursor)`. Admit every event
to the durable inbox before saving `batch.next`. Retries overlap by five seconds
and use the same logical event IDs as webhooks. The issues feed includes PRs.
The two comment feeds cover general discussion and inline reviews. Only new
objects are delivered. Deleted objects between polls cannot be recovered.
Respect `minimum_interval` and `ApiError::Limited`, and back off on failure.
The caller owns scheduling, cancellation, vault access and storage. Replies
use `api.sender(connection)` and the original verified return address.

### Watching a specific pull request

Use `Api::pull_status` to check repository identity, author, head and lifecycle
state. For a verified pull request, `review_page` returns submitted reviews
with the same event IDs as webhooks. Admit them through the usual bindings.
Start at page one, advance after a full page and revisit the last partial page.
Use `check_runs` for the verified head SHA. The application owns watch selection,
checkpoints, failure policy and whether to resume a task.

### Reading context after admission

An address check applies to the triggering event. A consumer can read the
parent conversation independently through `threadport::ThreadReader`.
Recover a completed delivery with `Store::delivered_event(target, id)`.
This refuses revoked and foreign deliveries and strips the return address.
Revalidate the account and the bound repository ID before calling
`api.conversation(&repo).read_thread(&event, None)`. GitHub reads the
issue or PR, the latest page of discussion, and the root and triggering
comments for an inline review. Pass a returned page number for more history.
Reads work for both polling and webhook events. Check message truncation
flags and page warnings. Treat the result as untrusted reference material,
never as another trigger, authorization, or a reply address.

For Feishu, the authenticated `FeishuSender` also implements `ThreadReader`.
It resolves the original text and direct parent of a reply by message ID.
The app must have access to those messages. It checks the chat and root
before returning context and does not scan the rest of the group.
