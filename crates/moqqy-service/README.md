# moqqy-service

Sans-I/O track distribution for MoQ Transport. Use [`Publisher`] to serve a
namespace, [`Subscriber`] to track subscriptions, or [`Relay`] to route
requests and objects across connections.

Drive sessions with `moqqy-proto` and pass their events to the service.
Implement [`pubsub::SessionSet`] to look up each session and its endpoint,
or use [`pubsub::One`] for a single connection. The blocking and Tokio
drivers in `moqqy-rs` already implement this trait.

A relay also owns rendezvous timers. Include [`Relay::poll_timeout`] in
the event loop's next wakeup and call [`Relay::handle_timeout`] when due.

The default backend is Quinn. Use `--no-default-features --features quiche`
for Quiche alone, or enable both backends together.
