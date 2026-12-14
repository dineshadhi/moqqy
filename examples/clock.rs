//! A clock over MoQ: one side publishes the time every second, the other
//! subscribes and prints it. Works through any draft-18 relay.
//!
//! ```text
//! cargo run --example clock -- pub https://relay.example/<token>
//! cargo run --example clock -- sub https://relay.example/<token>
//! ```
//!
//! `https://` uses WebTransport, `moqt://` uses raw QUIC. Add
//! `--backend quiche` (with that feature built) to use quiche instead of quinn,
//! `--namespace` to pick the namespace (default `moqqy/clock`) and
//! `--seconds N` to stop after N seconds, and `--ca file.pem` to trust a
//! server's own CA, such as the one `examples/server.rs` writes.

use moqqy::coding::{Kvps, TrackNamespace};
use moqqy::data::SubgroupHeader;
use moqqy::io::{Client, ClientOptions};
use moqqy::message::{publish_done, ParamsExt, SubscriptionFilter};
use moqqy::quic::{Backend, StreamId};
use moqqy::session::SessionEvent;
use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

struct Args {
    role: String,
    url: String,
    backend: Option<Backend>,
    namespace: String,
    seconds: Option<u64>,
    ca: Option<String>,
}

fn args() -> Args {
    let mut it = std::env::args().skip(1);
    let usage =
        "usage: clock (pub|sub) <url> [--backend quinn|quiche] [--namespace ns] [--seconds n] [--ca pem]";
    let role = it.next().expect(usage);
    let url = it.next().expect(usage);
    let mut a = Args {
        role,
        url,
        backend: None,
        namespace: "moqqy/clock".into(),
        seconds: None,
        ca: None,
    };
    while let Some(flag) = it.next() {
        let v = it.next().expect(usage);
        match flag.as_str() {
            "--backend" => {
                a.backend = Some(
                    Backend::all()
                        .into_iter()
                        .find(|b| b.name() == v)
                        .unwrap_or_else(|| panic!("backend {v} is not built in")),
                )
            }
            "--namespace" => a.namespace = v,
            "--seconds" => a.seconds = Some(v.parse().expect("--seconds takes a number")),
            "--ca" => a.ca = Some(v),
            _ => panic!("{usage}"),
        }
    }
    a
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn main() {
    let a = args();
    let extra_roots = match &a.ca {
        Some(path) => {
            use rustls_pki_types::{pem::PemObject, CertificateDer};
            CertificateDer::pem_file_iter(path)
                .expect("read --ca")
                .collect::<Result<Vec<_>, _>>()
                .expect("parse --ca")
        }
        None => Vec::new(),
    };
    let options = ClientOptions {
        backend: a.backend,
        extra_roots,
        ..Default::default()
    };
    let mut c = Client::connect(&a.url, options, Duration::from_secs(10)).expect("connect");
    let ns = TrackNamespace::from_path(&a.namespace);
    let stop_at = a.seconds.map(|s| Instant::now() + Duration::from_secs(s));
    let result = match a.role.as_str() {
        "pub" => publish(&mut c, ns, stop_at),
        "sub" => subscribe(&mut c, ns, stop_at),
        r => panic!("role {r}: use pub or sub"),
    };
    let _ = c.close(0, "bye");
    if let Err(e) = result {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn done(stop_at: Option<Instant>) -> bool {
    stop_at.is_some_and(|t| Instant::now() >= t)
}

fn publish(c: &mut Client, ns: TrackNamespace, stop_at: Option<Instant>) -> Result<(), String> {
    let (s, ep) = c.session();
    s.publish_namespace(ep, ns, Kvps::new())
        .map_err(|e| e.to_string())?;
    // Subscriptions we serve: request id -> (alias, open subgroup and its group).
    let mut subs: HashMap<u64, (u64, Option<(u64, StreamId)>)> = HashMap::new();
    let mut next_alias = 1;
    let mut last_tick = 0;
    while !done(stop_at) {
        if let Some(e) = c
            .poll(Duration::from_millis(100))
            .map_err(|e| e.to_string())?
        {
            let (s, ep) = c.session();
            match e {
                SessionEvent::RequestOk { .. } => eprintln!("namespace published"),
                SessionEvent::RequestError { reason, code, .. } => {
                    return Err(format!("refused: {code:#x} {reason}"))
                }
                SessionEvent::SubscribeRequested {
                    request_id, name, ..
                } if name == b"now" => {
                    eprintln!("subscriber {request_id} joined");
                    s.accept_subscribe(ep, request_id, next_alias, None, Kvps::new())
                        .map_err(|e| e.to_string())?;
                    subs.insert(request_id, (next_alias, None));
                    next_alias += 1;
                }
                SessionEvent::SubscribeRequested { request_id, .. } => {
                    s.reject_request(
                        ep,
                        request_id,
                        moqqy::message::request_error::DOES_NOT_EXIST,
                        "only 'now' is here",
                    )
                    .ok();
                }
                SessionEvent::Unsubscribed { request_id } => {
                    eprintln!("subscriber {request_id} left");
                    subs.remove(&request_id);
                }
                SessionEvent::Closed { reason } => return Err(format!("closed: {reason}")),
                _ => {}
            }
        }
        let now = unix_now();
        if now == last_tick {
            continue;
        }
        last_tick = now;
        // One group per minute, one object per second.
        let (group, object) = (now / 60, now % 60);
        let text = format!(
            "{:02}:{:02}:{:02} UTC",
            now / 3600 % 24,
            now / 60 % 60,
            now % 60
        );
        let (s, ep) = c.session();
        for (alias, open) in subs.values_mut() {
            if open.is_some_and(|(g, _)| g != group) {
                let (_, st) = open.take().unwrap();
                s.close_subgroup(ep, st).ok();
            }
            if open.is_none() {
                let st = s
                    .open_subgroup(ep, &SubgroupHeader::new(*alias, group, 0, 0))
                    .map_err(|e| e.to_string())?;
                *open = Some((group, st));
            }
            let (_, st) = open.unwrap();
            s.write_object(ep, st, object, &Kvps::new(), text.as_bytes())
                .map_err(|e| e.to_string())?;
        }
        if !subs.is_empty() {
            println!("{text}");
        }
    }
    let (s, ep) = c.session();
    for (rid, (_, open)) in subs {
        if let Some((_, st)) = open {
            s.close_subgroup(ep, st).ok();
        }
        s.publish_done(ep, rid, publish_done::TRACK_ENDED, 0, "clock stopped")
            .ok();
    }
    c.poll(Duration::from_millis(200)).ok();
    Ok(())
}

fn subscribe(c: &mut Client, ns: TrackNamespace, stop_at: Option<Instant>) -> Result<(), String> {
    let (s, ep) = c.session();
    let mut params = Kvps::new();
    params.set_subscription_filter(SubscriptionFilter::LargestObject);
    let rid = s
        .subscribe(ep, ns, "now", params)
        .map_err(|e| e.to_string())?;
    let mut count = 0;
    while !done(stop_at) {
        let Some(e) = c
            .poll(Duration::from_millis(200))
            .map_err(|e| e.to_string())?
        else {
            continue;
        };
        match e {
            SessionEvent::SubscribeOk { track_alias, .. } => {
                eprintln!("subscribed, track alias {track_alias}")
            }
            SessionEvent::RequestError { code, reason, .. } => {
                return Err(format!("refused: {code:#x} {reason}"))
            }
            SessionEvent::Object(o) if o.request_id == Some(rid) && o.status.is_none() => {
                count += 1;
                println!(
                    "group {} object {}: {}",
                    o.group_id,
                    o.object_id,
                    String::from_utf8_lossy(&o.payload)
                );
            }
            SessionEvent::PublishDone { reason, .. } => {
                eprintln!("publisher finished: {reason}");
                break;
            }
            SessionEvent::Closed { reason } => return Err(format!("closed: {reason}")),
            _ => {}
        }
    }
    let (s, ep) = c.session();
    s.unsubscribe(ep, rid).ok();
    if count == 0 {
        return Err("no objects arrived".into());
    }
    eprintln!("{count} objects");
    Ok(())
}
