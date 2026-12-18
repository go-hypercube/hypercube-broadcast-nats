# NATS broadcasting

Standalone ephemeral exact-channel fanout for `github.com/go-hypercube/hypercube-broadcast`, using Go 1.27.5 and pinned `github.com/nats-io/nats.go v1.56.0`. It uses Core NATS subjects, without queue groups, JetStream, durable history or publication retries. A gateway is optional.

```go
f, err := nats.New(nats.Options{
    Fanout: broadcast.FanoutOptions{Namespace: "my-app"},
    ClientOptions: sdk.Options{Url: "nats://127.0.0.1:4222"},
})
// Handle err. Open receives the whole subscription lifetime.
sub, err := f.Open(lifetime)
err = sub.Subscribe(operation, "orders:1")
// Publish completed events directly, or use broadcast.NewService to complete
// missing ID/time. Receive has one consumer and returns owned event data.
```

Always handle errors. Close subscribers before closing the fanout with a finite context. First Close stops admission and interrupts transport I/O; a timeout retains ownership and repeated Close continues joining. No drain is performed. Publication success means server protocol processing, never subscriber receipt or execution.

`OptionsFromConfig` reads explicit `config.Config` values only: shared `BROADCAST_NAMESPACE`, `BROADCAST_FANOUT_TIMEOUT`, `BROADCAST_MAX_EVENT_BYTES`, `BROADCAST_FANOUT_BUFFER_EVENTS`, `BROADCAST_FANOUT_BUFFER_BYTES`; required comma-separated `BROADCAST_NATS_URLS`; optional `_USERNAME`, `_PASSWORD`, `_TOKEN`. Present empty or malformed settings fail. Token and user/password authentication conflict, including URL credentials. Typed JWT/NKey authentication is retained with its required signing callback. Only `nats://` and `tls://` endpoints are accepted. TLS trust uses typed options. Namespaces isolate deployments and do not authorize users.

## Native SDK ownership

New validates and snapshots options without network I/O. Publishing has one lazy owned connection behind a context-aware gate. Each Open establishes a separate real INFO/CONNECT/PONG connection, including an empty session. Subscription changes require a real flush PONG; failed or ambiguous changes invalidate the complete session. Receive cancellation affects only that call.

Each Publish writes one PUB and calls FlushWithContext under the same operation budget. A plaintext observation guard latches protocol errors before native PONG processing, so an asynchronous callback cannot turn a permission rejection into success. A real observed successful PONG wins racing cancellation; a synthetic SDK close notification cannot. The actual PUB write boundary distinguishes pre-submission failure from an uncertain submission. Definitive permission/establishment-authorization rejection is ErrRejected, native payload-limit rejection is ErrTooLarge, establishment failure is ErrUnavailable, and interrupted submission is ErrSubmissionUncertain. Stale/expired/revoked/connection-limit errors retain their SDK identities and cannot establish whether a preceding PUB was accepted. Transport write failures are latched synchronously; a later PONG cannot hide a discarded native flush. Printable errors contain fixed text while errors.Is/As retain causes. Unwrapped native diagnostics may contain credentials or private subjects and require application redaction.

Driver-owned normalized fields:

- `AllowReconnect=false`, `RetryOnFailedConnect=false`, `ReconnectBufSize=-1`, `ReconnectOnFlusherError=false`, `MaxReconnect=0`.
- `NoRandomize=true`, `SkipHostLookup=true`; explicit endpoints are selected in order for bounded initial establishment only.
- `Timeout` and `FlusherTimeout` use the fanout operation timeout; `WriteBufferSize=4096`, `SubChanLen=BufferEvents`.
- `PingInterval=0`, `MaxPingsOut=1` prevent unrelated client heartbeat barriers. Server PING/PONG remains supported. Applications detect silent network failure through bounded changes/publications or their gateway policy.
- `SkipSubjectValidation=false`. Reconnect callbacks are disabled. The driver composes error/disconnect/close/connected/discovery/lame-duck callbacks, owns CustomDialer, and sets `NoCallbacksAfterClientClose=true`.

Native callbacks execute through one joined notification worker, with one coalesced pending notification. They are observational: they must not publish, subscribe, drain, mutate or synchronously close the provided native connection or fanout. Internal failure/drop handling precedes optional notifications. Slow optional observers can miss intermediate notifications; native Close notifications are suppressed during explicit cleanup. Callbacks must be concurrency safe and cooperate with cancellation/lifecycle. A blocked callback keeps cleanup incomplete and retains its dependencies. Callback panics terminate the owner safely. Native credential/TLS callbacks execute synchronously during the tracked establishment; no detached worker conceals an uncooperative callback.

In-process native servers and opaque context-free custom dialers are rejected. A custom dialer must implement both the native Dial interface and `DialContext(context.Context, string, string) (net.Conn, error)`; only DialContext is called and it must return a raw transport. Standard Dialer/local-address/IP/Resolver policy fields are copied without copying internal mutexes; resolver Dial remains borrowed. MultipathTCP policy is copied through its accessor/setter, and native AllowMultipathTCP overrides it for prepared standard dialing; it does not affect custom dialers. Physical dial and TLS verification happen before handing the transport to the SDK once. No replacement dial can succeed for that owner.

## Verified TLS and aggregate bounds

Both TLS-first and INFO-then-TLS are supported. TLSConfig, RootCAsCB or TLSCertCB require TLS, as in the pinned SDK. InsecureSkipVerify is rejected. The driver completes verification before using SkipTLSHandshake. For INFO-then-TLS it excludes plaintext discovery endpoints from the replayed INFO and preserves subsequent authenticated discovery. Configure ServerName when an IP endpoint's certificate uses a DNS name. See the [pinned SDK security release](https://github.com/nats-io/nats.go/releases/tag/v1.56.0).

TLS snapshots clone root/client pools, DER/OCSP/SCT/signature collections, protocol/cipher/curve/ECH slices and the deprecated selection map. Parsed Leaf certificates, opaque private keys and session caches remain borrowed immutable or concurrency-safe objects; callbacks remain borrowed. Values returned by TLS callbacks are used within the tracked establishment and must be safe for that use.

The ingress guard runs above verified TLS and checks MSG/HMSG lengths before native payload allocation. It caps a protocol line at4096 bytes, subjects at512 bytes, header metadata at4096 bytes, and each event payload at MaxEventBytes. It rejects unknown/mismatched SIDs. A bounded4096-byte reader and fixed native socket buffers are separate from queued event storage. INFO metadata is limited to1024 updates and256 discovery endpoints per owner.

All subjects feed one native channel bounded by BufferEvents. Ingress reserves aggregate event-count and wire-body bytes before SDK retention. The sole receiver transfers that charge into canonical event bytes; there is one BufferBytes allowance across native and canonical queues. HMSG header bytes are charged until conversion. Unsubscribe waits for its PONG, then the sole receiver discards removed-channel messages and reclaims reservations for native-discarded in-flight frames before returning. Cleanup seals ingress and joins its active observation before resetting reservations; subsequent native reads cannot invoke observers or reserve more bytes. A slow-consumer/drop notification or count/byte overflow invalidates the whole session. Invalid envelopes or subject/channel mismatches also terminate it. Other sessions and publishers remain independent.

## Verification and release

Set `BROADCAST_TEST_NATS_URL=nats://127.0.0.1:14222` for real-service conformance and cross-instance tests against `nats:2.15.3`. An explicitly configured service must work; a failed configured endpoint never skips. Without the variable only real-service cases skip. Protocol/TLS fixtures bind ephemeral loopback listeners and always run.

Run `go mod tidy`, `make fmt`, `make lint`, `make test`, and `go test -mod=readonly -race -count=1 -timeout=5m ./...` with the endpoint exported. This needs local socket access, without hosted services or production credentials.

Relative module replacements support coordinated sibling development. Publish the foundation first, replace placeholder requirements with released versions and remove local replacements before driver release. No module was published during implementation. F12 supplies the coordinated CI/release gate.
