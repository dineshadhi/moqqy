//! The unified QUIC API, run on every pair of backends.

mod common;

use bytes::Bytes;
use common::*;
use moqqy::quic::loopback::Loopback;
use moqqy::quic::{CloseReason, ConnectionHandle, Dir, Error, Event, Read, StreamId};

const ALPN: &[u8] = b"moqqy-test";

type Events = Vec<(ConnectionHandle, Event)>;

struct Conn {
    lo: Loopback,
    ch: ConnectionHandle,
    sh: ConnectionHandle,
    cev: Events,
    sev: Events,
}

fn has(ev: &[(ConnectionHandle, Event)], f: impl Fn(&Event) -> bool) -> bool {
    ev.iter().any(|(_, e)| f(e))
}

fn connected(cb: moqqy::quic::Backend, sb: moqqy::quic::Backend) -> Conn {
    eprintln!("pair {cb:?}->{sb:?}");
    let (mut lo, ch) = pair(cb, sb, &[ALPN], &[ALPN]);
    let (mut cev, mut sev) = (Vec::new(), Vec::new());
    run_until(&mut lo, &mut cev, &mut sev, |_, c, s| {
        has(c, |e| *e == Event::Connected) && has(s, |e| *e == Event::Connected)
    });
    let sh = sev
        .iter()
        .find(|(_, e)| matches!(e, Event::Accepted { .. }))
        .expect("server saw the connection")
        .0;
    Conn {
        lo,
        ch,
        sh,
        cev,
        sev,
    }
}

/// Reads everything currently available on a stream.
fn drain(
    lo: &mut Loopback,
    server: bool,
    h: ConnectionHandle,
    id: StreamId,
    out: &mut Vec<u8>,
) -> Result<bool, Error> {
    let ep = if server { &mut lo.b } else { &mut lo.a };
    let mut buf = [0u8; 4096];
    loop {
        match ep.read(h, id, &mut buf)? {
            Read::Data(n) => out.extend_from_slice(&buf[..n]),
            Read::Fin => return Ok(true),
            Read::Blocked => return Ok(false),
        }
    }
}

#[test]
fn handshake_and_alpn() {
    for (cb, sb) in backend_pairs() {
        let c = connected(cb, sb);
        assert_eq!(c.lo.a.alpn(c.ch).as_deref(), Some(ALPN), "{cb:?}->{sb:?}");
        assert_eq!(c.lo.b.alpn(c.sh).as_deref(), Some(ALPN), "{cb:?}->{sb:?}");
        assert_eq!(c.lo.b.remote_address(c.sh), Some(addr(CLIENT_ADDR)));
    }
}

#[test]
fn bidi_stream_echo_with_flow_control() {
    // 6 MiB is more than one stream's window, so writes must wait for Writable.
    let payload: Vec<u8> = (0..6 * 1024 * 1024u32).map(|i| (i % 251) as u8).collect();
    for (cb, sb) in backend_pairs() {
        let Conn {
            mut lo,
            ch,
            sh,
            mut cev,
            mut sev,
        } = connected(cb, sb);
        let id = lo.a.open_stream(ch, Dir::Bi).unwrap().unwrap();
        assert!(id.is_bidi() && id.is_client_initiated());
        let mut sent = 0;
        let mut server_got = Vec::new();
        let mut server_fin = false;
        let mut echoed = 0;
        let mut server_done = false;
        let mut client_got = Vec::new();
        let mut client_fin = false;
        run_until(&mut lo, &mut cev, &mut sev, |lo, _, _| {
            if sent < payload.len() {
                sent += lo.a.write(ch, id, &payload[sent..], true).unwrap();
            }
            if !server_fin {
                server_fin = drain(lo, true, sh, id, &mut server_got).unwrap();
            }
            if !server_done && (echoed < server_got.len() || server_fin) {
                let n =
                    lo.b.write(sh, id, &server_got[echoed..], server_fin)
                        .unwrap();
                echoed += n;
                server_done = server_fin && echoed == server_got.len();
            }
            if !client_fin {
                client_fin = drain(lo, false, ch, id, &mut client_got).unwrap();
            }
            client_fin
        });
        assert!(
            has(&sev, |e| *e == Event::StreamOpened(id)),
            "{cb:?}->{sb:?}"
        );
        assert_eq!(server_got.len(), payload.len());
        assert!(client_got == payload, "{cb:?}->{sb:?} echo differs");
    }
}

#[test]
fn uni_streams_both_ways() {
    for (cb, sb) in backend_pairs() {
        let Conn {
            mut lo,
            ch,
            sh,
            mut cev,
            mut sev,
        } = connected(cb, sb);
        let up = lo.a.open_stream(ch, Dir::Uni).unwrap().unwrap();
        assert_eq!(lo.a.write(ch, up, b"to server", true).unwrap(), 9);
        let down = lo.b.open_stream(sh, Dir::Uni).unwrap().unwrap();
        assert!(down.is_uni() && !down.is_client_initiated());
        assert_eq!(lo.b.write(sh, down, b"to client", true).unwrap(), 9);
        let (mut a, mut b) = (Vec::new(), Vec::new());
        let (mut af, mut bf) = (false, false);
        run_until(&mut lo, &mut cev, &mut sev, |lo, _, _| {
            if !bf {
                bf = drain(lo, true, sh, up, &mut b).unwrap_or(false);
            }
            if !af {
                af = drain(lo, false, ch, down, &mut a).unwrap_or(false);
            }
            af && bf
        });
        assert_eq!(a, b"to client");
        assert_eq!(b, b"to server");
        assert!(has(&cev, |e| *e == Event::StreamOpened(down)));
        assert!(has(&sev, |e| *e == Event::StreamOpened(up)));

        // The wrong direction of a uni stream is an error, never a panic.
        let mut buf = [0u8; 4];
        assert!(lo.a.read(ch, up, &mut buf).is_err());
        assert!(lo.a.stop(ch, up, 0).is_err());
        assert!(lo.b.write(sh, up, b"x", false).is_err());
        assert!(lo.b.reset(sh, up, 0).is_err());
    }
}

#[test]
fn datagrams() {
    for (cb, sb) in backend_pairs() {
        let Conn {
            mut lo,
            ch,
            sh,
            mut cev,
            mut sev,
        } = connected(cb, sb);
        assert!(lo.a.max_datagram_size(ch).unwrap() > 1000, "{cb:?}->{sb:?}");
        lo.a.send_datagram(ch, Bytes::from_static(b"ping")).unwrap();
        let mut got = None;
        run_until(&mut lo, &mut cev, &mut sev, |lo, _, s| {
            if has(s, |e| *e == Event::DatagramReceived) && got.is_none() {
                got = lo.b.recv_datagram(sh);
            }
            got.is_some()
        });
        assert_eq!(got.unwrap(), Bytes::from_static(b"ping"));
        lo.b.send_datagram(sh, Bytes::from_static(b"pong")).unwrap();
        let mut back = None;
        run_until(&mut lo, &mut cev, &mut sev, |lo, _, _| {
            back = back.take().or_else(|| lo.a.recv_datagram(ch));
            back.is_some()
        });
        assert_eq!(back.unwrap(), Bytes::from_static(b"pong"));
    }
}

#[test]
fn stats_count_traffic_and_loss() {
    // 512 KiB up while every seventh client packet is dropped: the client
    // must count what it sent and what it lost, the server what it received.
    let payload = vec![7u8; 512 * 1024];
    for (cb, sb) in backend_pairs() {
        let Conn {
            mut lo,
            ch,
            sh,
            mut cev,
            mut sev,
        } = connected(cb, sb);
        assert!(lo.a.stats(ConnectionHandle(u64::MAX)).is_none());
        let before = lo.a.stats(ch).expect("client stats");
        assert!(
            before.sent_packets > 0 && before.recv_packets > 0,
            "{cb:?}->{sb:?} {before:?}"
        );
        assert!(
            before.sent_bytes > 0 && before.recv_bytes > 0,
            "{cb:?}->{sb:?} {before:?}"
        );
        assert!(before.cwnd > 0, "{cb:?}->{sb:?} {before:?}");
        let mut n = 0u32;
        let client = addr(CLIENT_ADDR);
        lo.filter = Some(Box::new(move |from, _, _| {
            if from != client {
                return true;
            }
            n += 1;
            !n.is_multiple_of(7)
        }));
        let id = lo.a.open_stream(ch, Dir::Uni).unwrap().unwrap();
        let (mut sent, mut got, mut fin) = (0, Vec::new(), false);
        run_until(&mut lo, &mut cev, &mut sev, |lo, _, _| {
            if sent < payload.len() {
                sent += lo.a.write(ch, id, &payload[sent..], true).unwrap();
            }
            if !fin {
                fin = drain(lo, true, sh, id, &mut got).unwrap_or(false);
            }
            fin
        });
        assert_eq!(got.len(), payload.len(), "{cb:?}->{sb:?}");
        let after = lo.a.stats(ch).unwrap();
        assert!(
            after.sent_bytes >= before.sent_bytes + payload.len() as u64,
            "{cb:?}->{sb:?} {after:?}"
        );
        assert!(
            after.lost_packets > 0 && after.lost_bytes > 0,
            "{cb:?}->{sb:?} {after:?}"
        );
        assert!(
            after.lost_packets < after.sent_packets,
            "{cb:?}->{sb:?} {after:?}"
        );
        if let Some(resent) = after.retransmitted_bytes {
            assert!(resent > 0, "{cb:?}->{sb:?} {after:?}");
        }
        let server = lo.b.stats(sh).unwrap();
        assert!(
            server.recv_bytes >= payload.len() as u64,
            "{cb:?}->{sb:?} {server:?}"
        );
    }
}

#[test]
fn reset_reaches_the_reader() {
    for (cb, sb) in backend_pairs() {
        let Conn {
            mut lo,
            ch,
            sh,
            mut cev,
            mut sev,
        } = connected(cb, sb);
        let id = lo.a.open_stream(ch, Dir::Uni).unwrap().unwrap();
        lo.a.write(ch, id, b"partial", false).unwrap();
        lo.flush();
        lo.a.reset(ch, id, 7).unwrap();
        let mut result = None;
        run_until(&mut lo, &mut cev, &mut sev, |lo, _, _| {
            let mut buf = Vec::new();
            if let Err(e) = drain(lo, true, sh, id, &mut buf) {
                result = Some(e);
            }
            result.is_some()
        });
        assert_eq!(result, Some(Error::Reset(7)), "{cb:?}->{sb:?}");
    }
}

#[test]
fn stop_sending_reaches_the_writer() {
    for (cb, sb) in backend_pairs() {
        let Conn {
            mut lo,
            ch,
            sh,
            mut cev,
            mut sev,
        } = connected(cb, sb);
        let id = lo.a.open_stream(ch, Dir::Uni).unwrap().unwrap();
        lo.a.write(ch, id, b"hello", false).unwrap();
        run_until(&mut lo, &mut cev, &mut sev, |_, _, s| {
            has(s, |e| *e == Event::StreamOpened(id))
        });
        lo.b.stop(sh, id, 9).unwrap();
        run_until(&mut lo, &mut cev, &mut sev, |lo, c, _| {
            has(c, |e| *e == Event::StreamStopped { id, code: 9 })
                || lo.a.write(ch, id, b"more", false) == Err(Error::Stopped(9))
        });
    }
}

#[test]
fn application_close_is_seen_by_the_peer() {
    for (cb, sb) in backend_pairs() {
        let Conn {
            mut lo,
            ch,
            sh,
            mut cev,
            mut sev,
        } = connected(cb, sb);
        let now = lo.now;
        lo.a.close(now, ch, 0x42, b"done");
        run_until(&mut lo, &mut cev, &mut sev, |_, _, s| {
            s.iter().any(|(h, e)| {
                *h == sh
                    && matches!(
                        e,
                        Event::Closed(CloseReason::Application {
                            remote: true,
                            code: 0x42,
                            ..
                        })
                    )
            })
        });
        assert!(has(&cev, |e| matches!(
            e,
            Event::Closed(CloseReason::Application {
                remote: false,
                code: 0x42,
                ..
            })
        )));
        assert!(lo.a.open_stream(ch, Dir::Bi).is_err());
    }
}

#[test]
fn alpn_mismatch_fails_the_handshake() {
    for (cb, sb) in backend_pairs() {
        eprintln!("pair {cb:?}->{sb:?}");
        let (mut lo, _) = pair(cb, sb, &[b"other"], &[ALPN]);
        let (mut cev, mut sev) = (Vec::new(), Vec::new());
        run_until(&mut lo, &mut cev, &mut sev, |_, c, _| {
            has(c, |e| matches!(e, Event::Closed(_)))
        });
        assert!(!has(&cev, |e| *e == Event::Connected), "{cb:?}->{sb:?}");
    }
}

#[test]
fn untrusted_certificate_fails_the_handshake() {
    use moqqy::quic::{ClientConfig, Endpoint, ServerConfig};
    for (cb, sb) in backend_pairs() {
        let server_pki = pki();
        let other_ca = pki().ca;
        let client = Endpoint::client(
            cb,
            addr(CLIENT_ADDR),
            ClientConfig::with_roots(vec![ALPN.to_vec()], vec![other_ca]),
        )
        .unwrap();
        let server = Endpoint::server(
            sb,
            addr(SERVER_ADDR),
            ServerConfig::new(vec![ALPN.to_vec()], server_pki.chain, server_pki.key),
        )
        .unwrap();
        let mut lo = Loopback::new(client, addr(CLIENT_ADDR), server, addr(SERVER_ADDR));
        let now = lo.now;
        lo.a.connect(now, addr(SERVER_ADDR), "localhost").unwrap();
        let (mut cev, mut sev) = (Vec::new(), Vec::new());
        run_until(&mut lo, &mut cev, &mut sev, |_, c, _| {
            has(c, |e| matches!(e, Event::Closed(_)))
        });
        assert!(!has(&cev, |e| *e == Event::Connected), "{cb:?}->{sb:?}");
    }
}
