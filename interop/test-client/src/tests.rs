//! The interop runner's test cases (docs/tests/TEST-CASES.md in
//! moq-interop-runner), each driving one or two blocking sessions.

use moqqy::coding::{param, Kvps, TrackNamespace};
use moqqy::io::{Client, ClientOptions};
use moqqy::message::request_error;
use moqqy::quic::Backend;
use moqqy::session::SessionEvent;
use std::time::{Duration, Instant};

pub struct Ctx {
    pub relay: String,
    pub skip_verify: bool,
    pub verbose: bool,
    pub backend: Option<Backend>,
}

pub enum Outcome {
    Pass,
    Fail(String),
}

/// What a test reports: its outcome and the sessions it opened, by role.
pub struct Report {
    pub outcome: Outcome,
    pub sessions: Vec<(&'static str, &'static str)>,
}

pub struct Test {
    pub name: &'static str,
    pub run: fn(&Ctx) -> Report,
}

pub const TESTS: &[Test] = &[
    Test {
        name: "setup-only",
        run: setup_only,
    },
    Test {
        name: "announce-only",
        run: announce_only,
    },
    Test {
        name: "publish-namespace-done",
        run: publish_namespace_done,
    },
    Test {
        name: "subscribe-namespace-lifecycle",
        run: subscribe_namespace_lifecycle,
    },
    Test {
        name: "publish-namespace-multi-publisher-retention",
        run: multi_publisher_retention,
    },
    Test {
        name: "subscribe-error",
        run: subscribe_error,
    },
    Test {
        name: "rendezvous-timeout",
        run: rendezvous_timeout,
    },
    Test {
        name: "announce-subscribe",
        run: announce_subscribe,
    },
    Test {
        name: "subscribe-before-announce",
        run: subscribe_before_announce,
    },
];

const TEST_NS: &str = "moq-test/interop";
const TEST_TRACK: &str = "test-track";

/// One session of a test, under its role name.
struct Conn {
    role: &'static str,
    client: Client,
    verbose: bool,
}

impl Conn {
    fn open(ctx: &Ctx, role: &'static str, deadline: Instant) -> Result<Conn, String> {
        let left = deadline.saturating_duration_since(Instant::now());
        let options = ClientOptions {
            backend: ctx.backend,
            skip_verify: ctx.skip_verify,
            implementation: Some(format!("moqqy-test-client/{}", env!("CARGO_PKG_VERSION"))),
            ..Default::default()
        };
        let client = Client::connect(&ctx.relay, options, left)
            .map_err(|e| format!("{role}: connect failed: {e}"))?;
        if ctx.verbose {
            eprintln!("# {role}: connected");
        }
        Ok(Conn {
            role,
            client,
            verbose: ctx.verbose,
        })
    }

    /// Runs the session for up to `wait` and returns the next event.
    fn next(&mut self, wait: Duration) -> Result<Option<SessionEvent>, String> {
        let ev = self
            .client
            .poll(wait)
            .map_err(|e| format!("{}: {e}", self.role))?;
        if let Some(e) = &ev {
            if self.verbose {
                eprintln!("# {}: {e:?}", self.role);
            }
            if let SessionEvent::Closed { reason } = e {
                return Err(format!("{}: session closed: {reason}", self.role));
            }
        }
        Ok(ev)
    }

    /// Waits for the first event `pick` accepts, until `deadline`.
    fn wait_for<T>(
        &mut self,
        deadline: Instant,
        what: &str,
        mut pick: impl FnMut(&SessionEvent) -> Option<T>,
    ) -> Result<T, String> {
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(format!("{}: timed out waiting for {what}", self.role));
            }
            if let Some(e) = self.next(left)? {
                if let Some(t) = pick(&e) {
                    return Ok(t);
                }
            }
        }
    }

    /// Announces a namespace and waits for REQUEST_OK.
    fn announce(&mut self, ns: &TrackNamespace, deadline: Instant) -> Result<u64, String> {
        let (s, ep) = self.client.session();
        let rid = s
            .publish_namespace(ep, ns.clone(), Kvps::new())
            .map_err(|e| format!("{}: PUBLISH_NAMESPACE: {e}", self.role))?;
        let ok = self.wait_for(deadline, "REQUEST_OK", |e| match e {
            SessionEvent::RequestOk { request_id, .. } if *request_id == rid => Some(Ok(())),
            SessionEvent::RequestError {
                request_id,
                code,
                reason,
                ..
            } if *request_id == rid => Some(Err(format!(
                "PUBLISH_NAMESPACE refused: {code:#x} {reason}"
            ))),
            _ => None,
        })?;
        ok.map_err(|e| format!("{}: {e}", self.role))?;
        Ok(rid)
    }

    /// Accepts any SUBSCRIBE that arrives while the session runs.
    fn serve_subscribes(&mut self, e: &SessionEvent, alias: &mut u64) -> Result<(), String> {
        if let SessionEvent::SubscribeRequested { request_id, .. } = e {
            *alias += 1;
            let (s, ep) = self.client.session();
            s.accept_subscribe(ep, *request_id, *alias, None, Kvps::new())
                .map_err(|e| format!("{}: SUBSCRIBE_OK: {e}", self.role))?;
        }
        Ok(())
    }

    /// Runs the session for `d`, failing if it closes.
    fn idle(&mut self, d: Duration) -> Result<(), String> {
        let until = Instant::now() + d;
        while Instant::now() < until {
            self.next(until.saturating_duration_since(Instant::now()))?;
        }
        Ok(())
    }

    fn close(self) {
        let _ = self.client.close(0, "");
    }
}

/// Collects the roles a test opened, for the report.
struct Run {
    transport: &'static str,
    roles: Vec<(&'static str, &'static str)>,
}

impl Run {
    fn new(ctx: &Ctx) -> Run {
        Run {
            transport: if ctx.relay.starts_with("https://") {
                "webtransport"
            } else {
                "quic"
            },
            roles: Vec::new(),
        }
    }

    fn open(&mut self, ctx: &Ctx, role: &'static str, deadline: Instant) -> Result<Conn, String> {
        let c = Conn::open(ctx, role, deadline)?;
        self.roles.push((role, self.transport));
        Ok(c)
    }

    fn report(self, r: Result<(), String>) -> Report {
        Report {
            outcome: match r {
                Ok(()) => Outcome::Pass,
                Err(m) => Outcome::Fail(m),
            },
            sessions: self.roles,
        }
    }
}

/// A namespace no other run of this client shares.
fn run_id() -> String {
    format!("{:032x}", rand::random::<u128>())
}

fn secs(s: f64) -> Instant {
    Instant::now() + Duration::from_secs_f64(s)
}

fn setup_only(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let c = run.open(ctx, "client", secs(2.0))?;
        c.close();
        Ok(())
    })();
    run.report(r)
}

fn announce_only(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let mut c = run.open(ctx, "publisher", secs(2.0))?;
        c.announce(&TrackNamespace::from_path(TEST_NS), secs(2.0))?;
        c.close();
        Ok(())
    })();
    run.report(r)
}

fn publish_namespace_done(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let mut c = run.open(ctx, "publisher", secs(2.0))?;
        let rid = c.announce(&TrackNamespace::from_path(TEST_NS), secs(2.0))?;
        let (s, ep) = c.client.session();
        s.cancel_request(ep, rid)
            .map_err(|e| format!("publisher: withdrawing the namespace: {e}"))?;
        // The relay must take the withdrawal without ending the session.
        c.idle(Duration::from_millis(300))?;
        c.close();
        Ok(())
    })();
    run.report(r)
}

/// Waits for NAMESPACE (`true`) or NAMESPACE_DONE (`false`) for `suffix` on
/// the namespace subscription `rid`.
fn wait_namespace(
    c: &mut Conn,
    rid: u64,
    suffix: &TrackNamespace,
    published: bool,
    deadline: Instant,
) -> Result<(), String> {
    let what = if published {
        "NAMESPACE"
    } else {
        "NAMESPACE_DONE"
    };
    c.wait_for(deadline, what, |e| match e {
        SessionEvent::NamespaceAdded {
            request_id,
            suffix: s,
        } if published && *request_id == rid && s == suffix => Some(()),
        SessionEvent::NamespaceRemoved {
            request_id,
            suffix: s,
        } if !published && *request_id == rid && s == suffix => Some(()),
        _ => None,
    })
}

fn subscribe_namespace(
    c: &mut Conn,
    prefix: &TrackNamespace,
    deadline: Instant,
) -> Result<u64, String> {
    let (s, ep) = c.client.session();
    let rid = s
        .subscribe_namespace(ep, prefix.clone(), Kvps::new())
        .map_err(|e| format!("{}: SUBSCRIBE_NAMESPACE: {e}", c.role))?;
    let r = c.wait_for(
        deadline,
        "REQUEST_OK for SUBSCRIBE_NAMESPACE",
        |e| match e {
            SessionEvent::RequestOk { request_id, .. } if *request_id == rid => Some(Ok(())),
            SessionEvent::RequestError {
                request_id,
                code,
                reason,
                ..
            } if *request_id == rid => Some(Err(format!("refused: {code:#x} {reason}"))),
            _ => None,
        },
    )?;
    r.map_err(|e| format!("{}: SUBSCRIBE_NAMESPACE {e}", c.role))?;
    Ok(rid)
}

fn subscribe_namespace_lifecycle(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let deadline = secs(5.0);
        let id = run_id();
        let prefix = TrackNamespace::from_path(&format!("moq-test/interop/{id}"));
        let child = TrackNamespace::from_path("ns");
        let full = TrackNamespace::from_path(&format!("moq-test/interop/{id}/ns"));
        let mut sub = run.open(ctx, "subscriber", deadline)?;
        let sid = subscribe_namespace(&mut sub, &prefix, deadline)?;
        let mut publ = run.open(ctx, "publisher", deadline)?;
        let pid = publ.announce(&full, deadline)?;
        wait_namespace(&mut sub, sid, &child, true, deadline)?;
        let (s, ep) = publ.client.session();
        s.cancel_request(ep, pid)
            .map_err(|e| format!("publisher: withdrawing the namespace: {e}"))?;
        publ.client.flush().map_err(|e| e.to_string())?;
        wait_namespace(&mut sub, sid, &child, false, deadline)?;
        publ.close();
        sub.close();
        Ok(())
    })();
    run.report(r)
}

fn multi_publisher_retention(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let deadline = secs(8.0);
        let id = run_id();
        let base = format!("moq-test/interop/{id}");
        let prefix = TrackNamespace::from_path(&base);
        let shared_s = TrackNamespace::from_path("shared");
        let sync_s = TrackNamespace::from_path("sync");
        let shared = TrackNamespace::from_path(&format!("{base}/shared"));
        let sync = TrackNamespace::from_path(&format!("{base}/sync"));

        let mut observer = run.open(ctx, "observer", deadline)?;
        let oid = subscribe_namespace(&mut observer, &prefix, deadline)?;
        let mut p1 = run.open(ctx, "publisher_1", deadline)?;
        let p1_shared = p1.announce(&shared, deadline)?;
        wait_namespace(&mut observer, oid, &shared_s, true, deadline)?;

        let mut p2 = run.open(ctx, "publisher_2", deadline)?;
        let p2_shared = p2.announce(&shared, deadline)?;
        let p2_sync = p2.announce(&sync, deadline)?;
        wait_namespace(&mut observer, oid, &sync_s, true, deadline)?;

        for rid in [p2_shared, p2_sync] {
            let (s, ep) = p2.client.session();
            s.cancel_request(ep, rid)
                .map_err(|e| format!("publisher_2: withdrawing: {e}"))?;
        }
        p2.client.flush().map_err(|e| e.to_string())?;
        wait_namespace(&mut observer, oid, &sync_s, false, deadline)?;

        let mut s1 = run.open(ctx, "subscriber_1", deadline)?;
        let s1id = subscribe_namespace(&mut s1, &prefix, deadline)?;
        let mut s2 = run.open(ctx, "subscriber_2", deadline)?;
        let s2id = subscribe_namespace(&mut s2, &prefix, deadline)?;
        wait_namespace(&mut s1, s1id, &shared_s, true, deadline)?;
        wait_namespace(&mut s2, s2id, &shared_s, true, deadline)?;

        let (s, ep) = p1.client.session();
        s.cancel_request(ep, p1_shared)
            .map_err(|e| format!("publisher_1: withdrawing: {e}"))?;
        p1.client.flush().map_err(|e| e.to_string())?;
        wait_namespace(&mut s1, s1id, &shared_s, false, deadline)?;
        wait_namespace(&mut s2, s2id, &shared_s, false, deadline)?;
        for c in [observer, p1, p2, s1, s2] {
            c.close();
        }
        Ok(())
    })();
    run.report(r)
}

/// Subscribes and waits for the answer: Ok(code) for REQUEST_ERROR, Err for
/// SUBSCRIBE_OK or a timeout.
fn subscribe_expecting_error(
    c: &mut Conn,
    ns: &str,
    params: Kvps,
    deadline: Instant,
) -> Result<u64, String> {
    let (s, ep) = c.client.session();
    let rid = s
        .subscribe(ep, TrackNamespace::from_path(ns), TEST_TRACK, params)
        .map_err(|e| format!("subscriber: SUBSCRIBE: {e}"))?;
    let r = c.wait_for(deadline, "REQUEST_ERROR", |e| match e {
        SessionEvent::RequestError {
            request_id, code, ..
        } if *request_id == rid => Some(Ok(*code)),
        SessionEvent::SubscribeOk { request_id, .. } if *request_id == rid => Some(Err(
            "received SUBSCRIBE_OK instead of REQUEST_ERROR".to_string(),
        )),
        _ => None,
    })?;
    r.map_err(|e| format!("subscriber: {e}"))
}

fn subscribe_error(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let deadline = secs(2.0);
        let mut c = run.open(ctx, "subscriber", deadline)?;
        subscribe_expecting_error(&mut c, "nonexistent/namespace", Kvps::new(), deadline)?;
        c.close();
        Ok(())
    })();
    run.report(r)
}

fn rendezvous_timeout(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let deadline = secs(2.0);
        let mut c = run.open(ctx, "subscriber", deadline)?;
        let mut params = Kvps::new();
        params.set_int(param::RENDEZVOUS_TIMEOUT, 500);
        let code = subscribe_expecting_error(&mut c, "nonexistent/rendezvous", params, deadline)?;
        c.close();
        if code != request_error::TIMEOUT {
            return Err(format!(
                "subscriber: REQUEST_ERROR code {code:#x}, expected TIMEOUT ({:#x})",
                request_error::TIMEOUT
            ));
        }
        Ok(())
    })();
    run.report(r)
}

fn announce_subscribe(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let deadline = secs(3.0);
        let ns = TrackNamespace::from_path(TEST_NS);
        let mut publ = run.open(ctx, "publisher", deadline)?;
        publ.announce(&ns, deadline)?;
        let mut sub = run.open(ctx, "subscriber", deadline)?;
        let (s, ep) = sub.client.session();
        let rid = s
            .subscribe(ep, ns, TEST_TRACK, Kvps::new())
            .map_err(|e| format!("subscriber: SUBSCRIBE: {e}"))?;
        let mut alias = 0;
        loop {
            if Instant::now() >= deadline {
                return Err("subscriber: timed out waiting for SUBSCRIBE_OK".into());
            }
            if let Some(e) = publ.next(Duration::from_millis(10))? {
                publ.serve_subscribes(&e, &mut alias)?;
            }
            match sub.next(Duration::from_millis(10))? {
                Some(SessionEvent::SubscribeOk { request_id, .. }) if request_id == rid => break,
                Some(SessionEvent::RequestError {
                    request_id,
                    code,
                    reason,
                    ..
                }) if request_id == rid => {
                    return Err(format!("subscriber: REQUEST_ERROR {code:#x} {reason}"))
                }
                _ => {}
            }
        }
        sub.close();
        publ.close();
        Ok(())
    })();
    run.report(r)
}

fn subscribe_before_announce(ctx: &Ctx) -> Report {
    let mut run = Run::new(ctx);
    let r = (|| {
        let deadline = secs(3.5);
        let ns = TrackNamespace::from_path(TEST_NS);
        let mut sub = run.open(ctx, "subscriber", deadline)?;
        let (s, ep) = sub.client.session();
        let rid = s
            .subscribe(ep, ns.clone(), TEST_TRACK, Kvps::new())
            .map_err(|e| format!("subscriber: SUBSCRIBE: {e}"))?;
        let start_pub = Instant::now() + Duration::from_millis(500);
        let mut publ: Option<Conn> = None;
        let mut announced = false;
        let mut alias = 0;
        loop {
            if Instant::now() >= deadline {
                return Err("subscriber: timed out waiting for an answer to SUBSCRIBE".into());
            }
            if publ.is_none() && Instant::now() >= start_pub {
                let mut p = run.open(ctx, "publisher", deadline)?;
                let (s, ep) = p.client.session();
                s.publish_namespace(ep, ns.clone(), Kvps::new())
                    .map_err(|e| format!("publisher: PUBLISH_NAMESPACE: {e}"))?;
                publ = Some(p);
            }
            if let Some(p) = publ.as_mut() {
                if let Some(e) = p.next(Duration::from_millis(10))? {
                    match &e {
                        SessionEvent::RequestOk { .. } => announced = true,
                        SessionEvent::RequestError { code, reason, .. } => {
                            return Err(format!(
                                "publisher: PUBLISH_NAMESPACE refused: {code:#x} {reason}"
                            ))
                        }
                        _ => p.serve_subscribes(&e, &mut alias)?,
                    }
                }
            }
            match sub.next(Duration::from_millis(10))? {
                // Either answer is valid: the relay held the SUBSCRIBE until
                // the namespace appeared, or refused it at once.
                Some(SessionEvent::SubscribeOk { request_id, .. })
                | Some(SessionEvent::RequestError { request_id, .. })
                    if request_id == rid =>
                {
                    break
                }
                _ => {}
            }
        }
        let _ = announced;
        sub.close();
        if let Some(p) = publ {
            p.close();
        }
        Ok(())
    })();
    run.report(r)
}
