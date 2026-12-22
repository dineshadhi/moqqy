//! The `client` example on tokio, with [`moqqy::tokio::Client`]. As `pub` it
//! publishes the time every second through any draft-18 relay; as `sub` it
//! subscribes and prints it, from a relay or straight from a server. Each
//! side is one `tokio::select!` loop over the session's events, a timer and
//! the stop time.
//!
//! ```text
//! cargo run --example tokio_client --features tokio -- pub https://relay.example/<token>
//! cargo run --example tokio_client --features tokio -- sub https://relay.example/<token>
//! cargo run --example tokio_client --features tokio -- sub moqt://localhost:4443/ --ca moqqy-server-ca.pem
//! ```
//!
//! It takes the same flags as the `client` example: `--backend quinn|quiche`,
//! `--namespace` (default `moqqy/clock`, track `now`), `--seconds N` and
//! `--ca file.pem`.

use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::message::SubscriptionFilter;
use moqqy::pubsub::{Publisher, PublisherEvent, Subscriber, SubscriberEvent};
use moqqy::session::SessionEvent;
use moqqy::tokio::Client;
use std::time::Duration;
use tokio::time::Sleep;

#[path = "common/client.rs"]
mod client;
use client::unix_now;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let usage = "usage: tokio_client (pub|sub) <url> [--backend quinn|quiche] [--namespace ns] \
                 [--seconds n] [--ca pem]";
    let a = client::args(usage);
    let mut c = Client::connect(&a.url, a.options(), Duration::from_secs(10))
        .await
        .expect("connect");
    let ns = TrackNamespace::from_path(&a.namespace);
    // Runs until --seconds have passed, or for as long as it takes.
    let stop = tokio::time::sleep(a.seconds.map_or(Duration::MAX / 4, Duration::from_secs));
    tokio::pin!(stop);
    let result = match a.role.as_str() {
        "pub" => publish(&mut c, ns, stop).await,
        "sub" => subscribe(&mut c, ns, stop).await,
        r => panic!("role {r}: use pub or sub"),
    };
    let _ = c.close(0, "bye").await;
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

async fn publish(
    c: &mut Client,
    ns: TrackNamespace,
    mut stop: std::pin::Pin<&mut Sleep>,
) -> Result<(), String> {
    let mut clock = Publisher::new(ns);
    clock.add_track("now", 0);
    let (s, ep) = c.session();
    clock.announce(s, ep).map_err(|e| e.to_string())?;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            e = c.next_event() => {
                let e = e.map_err(|e| e.to_string())?;
                let id = c.id();
                match clock.handle(c, id, &e) {
                    Some(PublisherEvent::Announced { .. }) => eprintln!("namespace published"),
                    Some(PublisherEvent::AnnounceRefused { code, reason, .. }) => {
                        return Err(format!("refused: {code:#x} {reason}"))
                    }
                    Some(PublisherEvent::Subscribed { request_id, .. }) => {
                        eprintln!("subscriber {request_id} joined")
                    }
                    Some(PublisherEvent::Unsubscribed { request_id, .. }) => {
                        eprintln!("subscriber {request_id} left")
                    }
                    _ => {}
                }
                if let SessionEvent::Closed { reason } = e {
                    return Err(format!("closed: {reason}"));
                }
            }
            _ = tick.tick() => {
                let now = unix_now();
                // One group per minute, numbered by the minute so numbers
                // keep rising if the clock restarts; one object per second.
                if clock.position(b"now").is_none_or(|at| at.group != now / 60) {
                    clock
                        .start_group(c, b"now", now / 60)
                        .map_err(|e| e.to_string())?;
                }
                let text = format!(
                    "{:02}:{:02}:{:02} UTC",
                    now / 3600 % 24,
                    now / 60 % 60,
                    now % 60
                );
                clock
                    .write(c, b"now", false, Kvps::new(), text.clone())
                    .map_err(|e| e.to_string())?;
                c.flush().await.map_err(|e| e.to_string())?;
                if clock.subscribers(b"now") > 0 {
                    println!("{text}");
                }
            }
            () = &mut stop => break,
        }
    }
    clock.end_track(c, b"now");
    c.flush().await.map_err(|e| e.to_string())?;
    Ok(())
}

async fn subscribe(
    c: &mut Client,
    ns: TrackNamespace,
    mut stop: std::pin::Pin<&mut Sleep>,
) -> Result<(), String> {
    let mut sub = Subscriber::new();
    let (s, ep) = c.session();
    let rid = sub
        .subscribe(s, ep, ns, "now", SubscriptionFilter::LargestObject)
        .map_err(|e| e.to_string())?;
    let mut count = 0;
    loop {
        let e = tokio::select! {
            e = c.next_event() => e.map_err(|e| e.to_string())?,
            () = &mut stop => break,
        };
        if let SessionEvent::Closed { reason } = &e {
            return Err(format!("closed: {reason}"));
        }
        match sub.handle(c.id(), &e) {
            Some(SubscriberEvent::Started { largest, .. }) => {
                eprintln!("subscribed, publisher at {largest:?}")
            }
            Some(SubscriberEvent::Refused { code, reason, .. }) => {
                return Err(format!("refused: {code:#x} {reason}"))
            }
            Some(SubscriberEvent::Object {
                group,
                object,
                payload,
                ..
            }) => {
                count += 1;
                println!(
                    "group {group} object {object}: {}",
                    String::from_utf8_lossy(&payload)
                );
            }
            Some(SubscriberEvent::Ended { reason, .. }) => {
                eprintln!("publisher finished: {reason}");
                break;
            }
            None => {}
        }
    }
    let (s, ep) = c.session();
    sub.unsubscribe(s, ep, rid).ok();
    if count == 0 {
        return Err("no objects arrived".into());
    }
    eprintln!("{count} objects");
    Ok(())
}
