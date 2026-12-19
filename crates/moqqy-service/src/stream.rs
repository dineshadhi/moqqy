use crate::{Connection, Result};
use moqqy::coding::{param, Kvps, Location};
use moqqy::message::{ParamsExt, SubscriptionFilter};
use moqqy::pubsub::{Publisher, PublisherEvent};
use moqqy::session::{ReceivedObject, SessionEvent};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::{timeout_at, Instant};

// Each group uses one ordered stream. A fixed object count gives both ends
// the same next location without putting framing bytes in the media.
const GROUP_SIZE: u64 = 128;
const MAX_PENDING_BYTES: usize = 16 * 1024 * 1024;

fn read_input(
    mut reader: impl Read,
    size: usize,
    rate: u32,
    tx: mpsc::Sender<io::Result<Vec<u8>>>,
) {
    // Limit how far a file can run ahead of the relay's late-group window.
    // Charge the preceding read, so a live source that already waited for
    // bytes pays no additional delay and the first chunk goes out at once.
    let mut next = std::time::Instant::now();
    loop {
        let mut buf = vec![0; size];
        match reader.read(&mut buf) {
            Ok(n) => {
                buf.truncate(n);
                if let Some(delay) = next.checked_duration_since(std::time::Instant::now()) {
                    std::thread::sleep(delay);
                }
                next =
                    std::time::Instant::now() + Duration::from_secs_f64(n as f64 / f64::from(rate));
                if tx.blocking_send(Ok(buf)).is_err() || n == 0 {
                    break;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => {
                let _ = tx.blocking_send(Err(e));
                break;
            }
        }
    }
}

pub async fn publish(
    config: &Connection,
    reader: Box<dyn Read + Send>,
    chunk_size: usize,
    rate: u32,
    priority: u8,
    drain: Duration,
) -> Result<()> {
    let mut client = config.connect().await?;
    let track = config.track.as_bytes();
    let mut publisher = Publisher::new(config.namespace());
    publisher.add_track(track, priority);
    let (session, ep) = client.session();
    publisher.announce(session, ep)?;
    let id = client.id();
    let idle = Duration::from_secs(config.idle_timeout);
    let mut deadline = Instant::now() + idle;
    let mut count = 0u64;
    // A blocking pipe read must never stall QUIC timers. Start it only once
    // a subscriber is ready, and bound read-ahead even for a fast file.
    let (tx, mut rx) = mpsc::channel(4);
    let mut input = Some((reader, tx));
    loop {
        let ready = publisher.subscribers(track) > 0;
        let writable = client.session().0.buffered_total() < 1024 * 1024;
        tokio::select! {
            event = client.next_event() => {
                let event = event?;
                if let SessionEvent::Closed { reason } = &event {
                    return Err(format!("session closed: {reason}").into());
                }
                match publisher.handle(&mut client, id, &event) {
                    Some(PublisherEvent::Announced { .. }) => eprintln!("namespace announced"),
                    Some(PublisherEvent::AnnounceRefused { reason, .. }) => return Err(reason.into()),
                    Some(PublisherEvent::Subscribed { .. }) => {
                        if let Some((reader, tx)) = input.take() {
                            std::thread::spawn(move || read_input(reader, chunk_size, rate, tx));
                            deadline = Instant::now() + idle;
                        }
                    }
                    Some(PublisherEvent::Unsubscribed { .. }) if publisher.subscribers(track) == 0 => {
                        return Err("subscriber disconnected before EOF".into());
                    }
                    _ => {}
                }
                client.flush().await?;
            }
            chunk = rx.recv(), if ready && writable => {
                let data = chunk.ok_or("input reader stopped unexpectedly")??;
                let eof = data.is_empty();
                publisher.write(&mut client, track, count.is_multiple_of(GROUP_SIZE), Kvps::new(), data)?;
                count += 1;
                client.flush().await?;
                if eof {
                    break;
                }
                deadline = Instant::now() + idle;
            }
            // Writable notifications can drain buffered data inside next_event
            // without producing an application event. Recheck the budget.
            _ = tokio::time::sleep(Duration::from_millis(5)), if !writable => {}
            _ = tokio::time::sleep_until(deadline) => return Err("publisher idle timeout".into()),
        }
    }
    publisher.end_track(&mut client, track);
    client.flush().await?;
    // QUIC connection close can overtake in-flight data. Drive the endpoint
    // through the drain interval so it can process ACKs and retransmit.
    let until = Instant::now() + drain;
    while let Ok(event) = timeout_at(until, client.next_event()).await {
        if let SessionEvent::Closed { reason } = event? {
            return Err(reason.into());
        }
    }
    if client.session().0.buffered_total() != 0 {
        return Err("send backlog remains; increase --drain-ms".into());
    }
    client.close(0, "finished").await?;
    Ok(())
}

#[derive(Default)]
struct Stream {
    next: Location,
    pending: BTreeMap<Location, ReceivedObject>,
    buffered: usize,
}

impl Stream {
    // QUIC can finish the next group first. Never hand a later fragment
    // to a decoder until every preceding byte has been written.
    fn receive(&mut self, object: ReceivedObject, out: &mut dyn Write) -> Result<bool> {
        let at = Location::new(object.group_id, object.object_id);
        if object.status.is_some()
            || object.subgroup_id != Some(0)
            || object.datagram
            || at.object >= GROUP_SIZE
            || at < self.next
        {
            return Err(format!("unexpected stream object at {at:?}").into());
        }
        self.buffered += object.payload.len();
        if self.pending.insert(at, object).is_some() {
            return Err("duplicate stream object".into());
        }
        while let Some(object) = self.pending.remove(&self.next) {
            if object.payload.is_empty() {
                if !self.pending.is_empty() {
                    return Err("data follows end marker".into());
                }
                out.flush()?;
                return Ok(true);
            }
            self.buffered -= object.payload.len();
            out.write_all(&object.payload)?;
            self.next.object += 1;
            if self.next.object == GROUP_SIZE {
                self.next.group += 1;
                self.next.object = 0;
            }
        }
        if self.buffered > MAX_PENDING_BYTES || self.pending.len() > 4096 {
            return Err(format!("missing media at {:?}", self.next).into());
        }
        Ok(false)
    }
}

pub async fn subscribe(config: &Connection, output: Option<PathBuf>, wait: u64) -> Result<()> {
    let mut client = config.connect().await?;
    let (session, ep) = client.session();
    let mut params = Kvps::new();
    params.set_subscription_filter(SubscriptionFilter::AbsoluteStart(Location::default()));
    params.set_int(param::RENDEZVOUS_TIMEOUT, wait * 1000);
    let rid = session.subscribe(ep, config.namespace(), config.track.as_bytes(), params)?;
    let mut stream = Stream::default();
    let mut writer: Option<Box<dyn Write>> = None;
    let idle = Duration::from_secs(config.idle_timeout);
    let mut deadline = Instant::now() + idle;
    loop {
        let event = timeout_at(deadline, client.next_event())
            .await
            .map_err(|_| format!("subscriber idle timeout at {:?}", stream.next))??;
        match event {
            SessionEvent::SubscribeOk { request_id, .. } if request_id == rid => {
                writer = Some(match &output {
                    Some(path) => Box::new(File::create_new(path)?),
                    None => Box::new(io::stdout().lock()),
                });
                deadline = Instant::now() + idle;
            }
            SessionEvent::Object(object) if object.request_id == Some(rid) => {
                let out = writer
                    .as_deref_mut()
                    .ok_or("media arrived before SUBSCRIBE_OK")?;
                if stream.receive(object, out)? {
                    client.close(0, "received").await?;
                    return Ok(());
                }
                deadline = Instant::now() + idle;
            }
            SessionEvent::RequestError { reason, .. } | SessionEvent::Closed { reason } => {
                return Err(reason.into());
            }
            SessionEvent::PublishDone { .. } | SessionEvent::RequestClosed { .. } => {
                return Err(format!("incomplete stream at {:?}", stream.next).into());
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chunk(group_id: u64, object_id: u64, data: &'static [u8]) -> ReceivedObject {
        ReceivedObject {
            track_alias: 1,
            request_id: Some(0),
            group_id,
            subgroup_id: Some(0),
            object_id,
            publisher_priority: None,
            properties: Kvps::new(),
            payload: data.into(),
            status: None,
            datagram: false,
            end_of_group: false,
        }
    }

    #[test]
    fn later_group_and_eof_wait_for_the_missing_tail() {
        let mut stream = Stream {
            next: Location::new(0, GROUP_SIZE - 1),
            ..Stream::default()
        };
        let mut out = Vec::new();
        assert!(!stream.receive(chunk(1, 0, b"second"), &mut out).unwrap());
        assert!(!stream.receive(chunk(1, 1, b""), &mut out).unwrap());
        assert!(out.is_empty());
        assert!(stream
            .receive(chunk(0, GROUP_SIZE - 1, b"first"), &mut out)
            .unwrap());
        assert_eq!(out, b"firstsecond");
        assert_eq!(stream.buffered, 0);
    }

    #[test]
    fn duplicate_data_is_never_written_twice() {
        let mut stream = Stream::default();
        let mut out = Vec::new();
        stream.receive(chunk(0, 0, b"once"), &mut out).unwrap();
        assert!(stream.receive(chunk(0, 0, b"once"), &mut out).is_err());
        assert_eq!(out, b"once");
    }
}
