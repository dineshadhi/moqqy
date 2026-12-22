//! The `server` example on tokio: one task, with `moqqy::tokio::Server` and a
//! one-second interval in a `tokio::select!`.
//!
//! ```text
//! cargo run --example tokio_server --features tokio -- --listen 127.0.0.1:4443
//! cargo run --example client -- sub moqt://localhost:4443/ --ca moqqy-server-ca.pem
//! cargo run --example client -- sub https://localhost:4443/ --ca moqqy-server-ca.pem
//! ```
//!
//! It takes the same flags as the `server` example: `--cert` and `--key`
//! (PEM files; with neither, it writes a throwaway CA to
//! `moqqy-server-ca.pem`), `--backend quinn|quiche` and `--seconds N`.

use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::message::request_error;
use moqqy::pubsub::{Publisher, PublisherEvent};
use moqqy::session::SessionEvent;
use moqqy::tokio::Server;
#[path = "common/server.rs"]
mod server;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const USAGE: &str = "usage: tokio_server [--listen addr:port] [--cert cert.pem --key key.pem] \
                     [--backend quinn|quiche] [--seconds n]";

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let (listen, options, seconds) = server::options(USAGE);
    let mut server = Server::bind(listen, options).await.expect("bind");
    eprintln!("listening on {}", server.local_addr().unwrap());

    let mut clock = Publisher::new(TrackNamespace::from_path("moqqy/clock"));
    clock.add_track("now", 0);
    let stop = tokio::time::sleep(seconds.map_or(Duration::MAX / 4, Duration::from_secs));
    tokio::pin!(stop);
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            event = server.next_event() => {
                let (id, event) = event.expect("socket");
                match clock.handle(&mut server, id, &event) {
                    Some(PublisherEvent::Subscribed { .. }) => eprintln!("{id:?} subscribed"),
                    Some(e) => eprintln!("{id:?}: {e:?}"),
                    None => match event {
                        SessionEvent::Requested { path, .. } => {
                            eprintln!("{id:?} asked for {path}");
                            if let Some((s, ep)) = server.session(id) {
                                s.accept(ep).ok();
                            }
                        }
                        SessionEvent::Ready { .. } => eprintln!("{id:?} is ready"),
                        SessionEvent::SubscribeRequested { request_id, .. } => {
                            // Not this publisher's namespace.
                            if let Some((s, ep)) = server.session(id) {
                                s.reject_request(
                                    ep,
                                    request_id,
                                    request_error::DOES_NOT_EXIST,
                                    "only moqqy/clock is here",
                                )
                                .ok();
                            }
                        }
                        SessionEvent::Closed { reason } => eprintln!("{id:?} left: {reason}"),
                        _ => {}
                    },
                }
            }
            _ = tick.tick() => {
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                let text = format!(
                    "{:02}:{:02}:{:02} UTC",
                    now / 3600 % 24,
                    now / 60 % 60,
                    now % 60
                );
                // A group per second, numbered by the time, as in `server`.
                if clock.start_group(&mut server, b"now", now).is_ok() {
                    clock
                        .write(&mut server, b"now", false, Kvps::new(), text)
                        .expect("the track exists");
                }
                server.flush().await.ok();
            }
            () = &mut stop => break,
        }
    }
    server.shutdown(0, "server stopping").await.ok();
}
