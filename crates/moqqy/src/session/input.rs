//! Reading: classifying the peer's streams, the control stream, data
//! streams and request streams, and turning what arrives into events.

use super::*;

#[derive(Debug)]
pub(super) struct InData {
    pub(super) dec: DataStreamDecoder,
    pub(super) header: Option<SubgroupHeader>,
    pub(super) subgroup_id: Option<u64>,
    /// The object whose payload is arriving, and its chunks so far.
    pub(super) current: Option<(ObjectHeader, Vec<Bytes>)>,
    /// A FETCH response stream: the FETCH of ours it answers.
    pub(super) fetch: Option<u64>,
    /// On a FETCH response stream, the object whose payload is arriving.
    pub(super) fetch_current: Option<(FetchObject, Vec<Bytes>)>,
}

impl InData {
    fn subgroup_object(&self, oh: ObjectHeader, payload: Bytes) -> ReceivedObject {
        let h = self.header.as_ref().expect("header before objects");
        ReceivedObject {
            track_alias: h.track_alias,
            request_id: None,
            group_id: h.group_id,
            subgroup_id: self.subgroup_id,
            object_id: oh.object_id,
            publisher_priority: h.publisher_priority,
            properties: oh.properties,
            payload,
            status: oh.status,
            datagram: false,
            end_of_group: false,
        }
    }
}

/// Joins payload chunks, without copying when there is only one.
pub(super) fn join_payload(mut chunks: Vec<Bytes>) -> Bytes {
    match chunks.len() {
        0 => Bytes::new(),
        1 => chunks.pop().expect("one chunk"),
        _ => {
            let total = chunks.iter().map(Bytes::len).sum();
            let mut joined = Vec::with_capacity(total);
            for c in &chunks {
                joined.extend_from_slice(c);
            }
            Bytes::from(joined)
        }
    }
}

pub(super) fn fetched_object(request_id: u64, o: FetchObject, payload: Bytes) -> SessionEvent {
    SessionEvent::FetchObject(FetchedObject {
        request_id,
        group_id: o.group_id,
        subgroup_id: o.subgroup_id,
        object_id: o.object_id,
        publisher_priority: o.publisher_priority,
        properties: o.properties,
        payload,
    })
}

impl Session {
    pub(super) fn on_readable(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        match self.streams.get(&id).map(|st| &st.kind) {
            Some(StreamKind::Unclassified(_)) => self.classify_uni(ep, id),
            Some(StreamKind::ControlIn(_)) => self.read_control(ep, id),
            Some(StreamKind::DataIn(_)) => self.read_data(ep, id),
            Some(StreamKind::Request(_)) => self.read_request(ep, id),
            _ => {
                self.drain(ep, id);
                Ok(())
            }
        }
    }

    /// Reads and drops what arrives on a stream the session is done with.
    /// QUIC frees a stream, and gives the peer its stream credit back, only
    /// once both directions are over, so the peer's end must still be read.
    pub(super) fn drain(&mut self, ep: &mut Endpoint, id: StreamId) {
        loop {
            match self.transport.read(ep, id, &mut self.scratch) {
                Ok(Read::Data(_)) => {}
                Ok(Read::Blocked) => return,
                Ok(Read::Fin) | Err(_) => break,
            }
        }
        self.read_ended(id);
        if !self.streams.contains_key(&id) {
            self.transport.forget(id);
        }
    }

    /// The peer's end of a stream has been read, or reset.
    pub(super) fn read_ended(&mut self, id: StreamId) {
        if let Some(st) = self.streams.get_mut(&id) {
            st.read_over = true;
        }
        self.retire(id);
    }

    /// Reads everything available into `buf`; returns true at FIN, and an
    /// error if the stream was reset.
    pub(super) fn read_all(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        buf: &mut Vec<u8>,
        limit: usize,
    ) -> Result<bool, TransportError> {
        loop {
            if buf.len() > limit {
                return Err(TransportError::Other("too much buffered".into()));
            }
            match self.transport.read(ep, id, &mut self.scratch)? {
                Read::Data(n) => buf.extend_from_slice(&self.scratch[..n]),
                Read::Fin => return Ok(true),
                Read::Blocked => return Ok(false),
            }
        }
    }

    pub(super) fn classify_uni(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        let Some(StreamKind::Unclassified(buf)) = self.streams.get_mut(&id).map(|st| &mut st.kind)
        else {
            return Ok(());
        };
        let mut buf = std::mem::take(buf);
        // Read only a little: the first varint decides what the stream is.
        let mut chunk = [0u8; 16];
        let ty = loop {
            match u64::decode(&mut &buf[..]) {
                Ok(t) => break t,
                Err(DecodeError::Short) => {}
                Err(e) => return Err(e.to_string()),
            }
            match self.transport.read(ep, id, &mut chunk) {
                Ok(Read::Data(n)) => buf.extend_from_slice(&chunk[..n]),
                Ok(Read::Blocked) => {
                    self.set_kind(id, StreamKind::Unclassified(buf));
                    return Ok(());
                }
                Ok(Read::Fin) | Err(_) => {
                    self.set_kind(id, StreamKind::Done);
                    self.read_ended(id);
                    return Ok(());
                }
            }
        };
        if ty == message::SETUP_TYPE {
            if self.control_in.is_some() {
                return Err("second control stream".into());
            }
            self.control_in = Some(id);
            self.set_kind(id, StreamKind::ControlIn(buf));
            return self.read_control(ep, id);
        }
        let mut dec = DataStreamDecoder::new();
        dec.push(&buf);
        self.set_kind(
            id,
            StreamKind::DataIn(Box::new(InData {
                dec,
                header: None,
                subgroup_id: None,
                current: None,
                fetch: None,
                fetch_current: None,
            })),
        );
        self.read_data(ep, id)
    }

    pub(super) fn set_kind(&mut self, id: StreamId, kind: StreamKind) {
        if let Some(st) = self.streams.get_mut(&id) {
            st.kind = kind;
        }
    }

    pub(super) fn read_control(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        let Some(StreamKind::ControlIn(buf)) = self.streams.get_mut(&id).map(|st| &mut st.kind)
        else {
            return Ok(());
        };
        let mut buf = std::mem::take(buf);
        let fin = self
            .read_all(ep, id, &mut buf, MAX_CONTROL)
            .map_err(|e| format!("control stream: {e}"))?;
        loop {
            if self.state != State::Ready {
                match Setup::parse(&buf).map_err(|e| format!("SETUP: {e}"))? {
                    Some((setup, used)) => {
                        buf.drain(..used);
                        if self.role == Role::Server {
                            self.send_setup(ep).map_err(|e| e.to_string())?;
                        }
                        self.state = State::Ready;
                        self.peer_options = Some(setup.options.clone());
                        self.events.push_back(SessionEvent::Ready {
                            peer_options: setup.options,
                        });
                        continue;
                    }
                    None => break,
                }
            }
            match Message::parse(&buf).map_err(|e| format!("control stream: {e}"))? {
                Some((Message::GoAway(GoAway { uri }), used)) => {
                    buf.drain(..used);
                    self.events.push_back(SessionEvent::GoAway { uri });
                }
                Some((m, _)) => return Err(format!("{} on the control stream", m.name())),
                None => break,
            }
        }
        self.set_kind(id, StreamKind::ControlIn(buf));
        if fin {
            return Err("peer closed its control stream".into());
        }
        Ok(())
    }

    pub(super) fn read_data(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        // Straight from the transport into the stream's decoder, as the
        // chunks QUIC received: payloads are slices of them, not copies.
        // Flow control bounds how much can be waiting.
        let fin = loop {
            let read = self.transport.read_chunk(ep, id, READ_CHUNK);
            let Some(d) = data_in(&mut self.streams, id) else {
                return Ok(());
            };
            match read {
                Ok(Chunk::Data(b)) => d.dec.push_bytes(b),
                Ok(Chunk::Fin) => break true,
                Ok(Chunk::Blocked) => break false,
                Err(_) => {
                    // A reset data stream just ends; objects already seen stand.
                    self.data_stream_ended(id);
                    return Ok(());
                }
            }
        };
        let Some(d) = data_in(&mut self.streams, id) else {
            return Ok(());
        };
        if fin {
            d.dec.finish();
        }
        let mut got = Vec::new();
        let mut fetched = Vec::new();
        let mut failed = None;
        let mut unwanted = false;
        loop {
            let ev = match d.dec.poll() {
                Ok(Some(ev)) => ev,
                Ok(None) => break,
                Err(e) => {
                    failed = Some(format!("data stream: {e}"));
                    break;
                }
            };
            match ev {
                DataEvent::Subgroup(h) => {
                    let n = self.alias_streams.entry(h.track_alias).or_default();
                    n.seen += 1;
                    n.open += 1;
                    d.subgroup_id = match h.subgroup_id {
                        SubgroupId::Zero => Some(0),
                        SubgroupId::Explicit(s) => Some(s),
                        SubgroupId::FirstObject => None,
                    };
                    d.header = Some(h);
                }
                DataEvent::Object(oh) => {
                    d.subgroup_id.get_or_insert(oh.object_id);
                    if oh.payload_len > MAX_OBJECT as u64 {
                        failed = Some("object too large".into());
                        break;
                    }
                    if oh.status.is_some() || oh.payload_len == 0 {
                        got.push(d.subgroup_object(oh, Bytes::new()));
                    } else {
                        // Chunks are kept as they come: the declared length
                        // is the peer's word, so nothing is reserved for it.
                        d.current = Some((oh, Vec::new()));
                    }
                }
                DataEvent::Payload(p) => {
                    if let Some((_, chunks)) = &mut d.current {
                        chunks.push(p);
                    } else if let Some((_, chunks)) = &mut d.fetch_current {
                        chunks.push(p);
                    }
                }
                DataEvent::ObjectEnd if d.fetch.is_some() => {
                    if let (Some((o, chunks)), Some(rid)) = (d.fetch_current.take(), d.fetch) {
                        fetched.push(fetched_object(rid, o, join_payload(chunks)));
                    }
                }
                DataEvent::ObjectEnd => {
                    if let Some((oh, chunks)) = d.current.take() {
                        got.push(d.subgroup_object(oh, join_payload(chunks)));
                    }
                }
                DataEvent::Fetch { request_id } => {
                    let Some(order) = self.fetches_in.get(&request_id) else {
                        // A response to a FETCH we no longer wait for: ask
                        // the peer to stop rather than download it.
                        unwanted = true;
                        break;
                    };
                    d.dec.set_fetch_order(*order);
                    d.fetch = Some(request_id);
                }
                DataEvent::FetchRecord(rec) => {
                    let Some(rid) = d.fetch else { continue };
                    match rec {
                        FetchRecord::Object(o) => {
                            if o.payload_len > MAX_OBJECT as u64 {
                                failed = Some("object too large".into());
                                break;
                            }
                            if o.payload_len == 0 {
                                fetched.push(fetched_object(rid, o, Bytes::new()));
                            } else {
                                d.fetch_current = Some((o, Vec::new()));
                            }
                        }
                        FetchRecord::NotExist { end } => fetched.push(SessionEvent::FetchSkipped {
                            request_id: rid,
                            end,
                            unknown: false,
                        }),
                        FetchRecord::Unknown { end } => fetched.push(SessionEvent::FetchSkipped {
                            request_id: rid,
                            end,
                            unknown: true,
                        }),
                    }
                }
            }
        }
        for o in got {
            self.emit_object(o);
        }
        self.events.extend(fetched);
        if let Some(reason) = failed {
            let _ = self.transport.stop(ep, id, 0);
            self.data_stream_ended(id);
            return Err(reason);
        }
        if unwanted {
            // A response to a FETCH we no longer wait for: ask the peer to
            // stop rather than download it.
            let _ = self.transport.stop(ep, id, reset_code::CANCELLED);
            self.set_kind(id, StreamKind::Done);
            self.read_ended(id);
            return Ok(());
        }
        if fin || data_in(&mut self.streams, id).is_some_and(|d| d.dec.is_done()) {
            self.data_stream_ended(id);
        }
        Ok(())
    }

    /// Drops a finished data stream and releases any PUBLISH_DONE that was
    /// waiting for it.
    pub(super) fn data_stream_ended(&mut self, id: StreamId) {
        let Some(st) = self.streams.get_mut(&id) else {
            return;
        };
        let StreamKind::DataIn(d) = std::mem::replace(&mut st.kind, StreamKind::Done) else {
            return;
        };
        self.read_ended(id);
        if let Some(rid) = d.fetch {
            self.fetch_ended(rid, d.dec.is_done());
            return;
        }
        let Some(h) = d.header else { return };
        if let Some(n) = self.alias_streams.get_mut(&h.track_alias) {
            n.open = n.open.saturating_sub(1);
            // Keep the count while a SUBSCRIBE_OK may still name this alias.
            if n.open == 0
                && !self.aliases.contains_key(&h.track_alias)
                && self.unanswered_subscribes == 0
            {
                self.alias_streams.remove(&h.track_alias);
            }
        }
        self.release_done();
    }

    /// The response stream of a FETCH of ours ended.
    // The request and its response use different QUIC streams. A reset
    // or refusal can race with a partially decoded object. Remove the
    // request first so a late response header cannot attach to it. Drop
    // existing decoders directly since normal EOF would emit FetchDone.
    pub(super) fn discard_incoming_fetch(&mut self, ep: &mut Endpoint, rid: u64) {
        if self.fetches_in.remove(&rid).is_none() {
            return;
        }
        let responses: Vec<StreamId> = self
            .streams
            .iter()
            .filter(|(_, st)| matches!(&st.kind, StreamKind::DataIn(d) if d.fetch == Some(rid)))
            .map(|(id, _)| *id)
            .collect();
        for id in responses {
            let _ = self.transport.stop(ep, id, reset_code::CANCELLED);
            self.set_kind(id, StreamKind::Done);
            self.read_ended(id);
        }
    }

    pub(super) fn fetch_ended(&mut self, rid: u64, complete: bool) {
        if self.fetches_in.remove(&rid).is_none() {
            return;
        }
        self.events.push_back(SessionEvent::FetchDone {
            request_id: rid,
            complete,
        });
        // The request needs nothing more from either side once it is
        // answered; until then FETCH_OK or REQUEST_ERROR may still come.
        if let Some(id) = self.by_request.get(&rid).copied() {
            if let Some(r) = self.req_mut(id) {
                r.done = true;
                if r.answered {
                    self.to_finish.push(id);
                }
            }
        }
    }

    /// True while a data stream counted by a PUBLISH_DONE may still bring
    /// objects for `alias`.
    pub(super) fn streams_pending(&self, alias: u64, stream_count: u64) -> bool {
        let n = self.alias_streams.get(&alias).copied().unwrap_or_default();
        n.open > 0 || n.seen < stream_count
    }

    /// Reports the PUBLISH_DONEs whose data streams have all ended, and
    /// forgets their aliases.
    pub(super) fn release_done(&mut self) {
        if self.pending_done.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.pending_done);
        for p in pending {
            let overdue = matches!((p.deadline, self.now), (Some(d), Some(now)) if now >= d);
            if !overdue && self.streams_pending(p.track_alias, p.stream_count) {
                self.pending_done.push(p);
                continue;
            }
            self.events.push_back(p.event);
            if !self.by_request.contains_key(&p.request_id) {
                self.forget_alias(p.request_id);
            }
        }
    }

    /// Forgets the aliases of a request, unless a held PUBLISH_DONE still
    /// needs them.
    pub(super) fn forget_alias(&mut self, rid: u64) {
        if self.pending_done.iter().any(|p| p.request_id == rid) {
            return;
        }
        let gone: Vec<u64> = self
            .aliases
            .iter()
            .filter(|(_, v)| **v == rid)
            .map(|(a, _)| *a)
            .collect();
        for a in gone {
            self.aliases.remove(&a);
            if self.alias_streams.get(&a).is_some_and(|n| n.open == 0) {
                self.alias_streams.remove(&a);
            }
        }
    }

    /// Queues an object, or holds it while its alias may still be unknown.
    pub(super) fn emit_object(&mut self, mut o: ReceivedObject) {
        o.request_id = self.aliases.get(&o.track_alias).copied();
        // On the wire an empty object is a zero length with status Normal;
        // to the application it is an object like any other.
        if o.status == Some(ObjectStatus::Normal) {
            o.status = None;
        }
        if o.request_id.is_none()
            && self.awaiting_subscribe_ok()
            && self.held_bytes + o.payload.len() <= MAX_OBJECT
            && self.held.len() < 1024
        {
            self.held_bytes += o.payload.len();
            self.held.push(o);
            return;
        }
        self.events.push_back(SessionEvent::Object(o));
    }

    pub(super) fn awaiting_subscribe_ok(&self) -> bool {
        self.unanswered_subscribes > 0
    }

    /// Releases held objects that now have a known alias, and all of them
    /// once no SUBSCRIBE waits for an answer.
    pub(super) fn release_held(&mut self) {
        let waiting = self.awaiting_subscribe_ok();
        if !waiting {
            // Counts for aliases that no answer named are no longer needed.
            let aliases = &self.aliases;
            self.alias_streams
                .retain(|a, n| n.open > 0 || aliases.contains_key(a));
        }
        if self.held.is_empty() {
            return;
        }
        let held = std::mem::take(&mut self.held);
        self.held_bytes = 0;
        for mut o in held {
            o.request_id = self.aliases.get(&o.track_alias).copied();
            if o.request_id.is_none() && waiting {
                self.held_bytes += o.payload.len();
                self.held.push(o);
            } else {
                self.events.push_back(SessionEvent::Object(o));
            }
        }
    }

    pub(super) fn read_request(&mut self, ep: &mut Endpoint, id: StreamId) -> Result<(), String> {
        let Some(r) = self.req_mut(id) else {
            return Ok(());
        };
        let mut buf = std::mem::take(&mut r.inbuf);
        let r = self.read_all(ep, id, &mut buf, MAX_CONTROL);
        let fin = match r {
            Ok(f) => f,
            Err(TransportError::Reset(_)) | Err(TransportError::Closed) => {
                self.set_read_over(id);
                self.request_gone(ep, id, true);
                return Ok(());
            }
            Err(e) => return Err(e.to_string()),
        };
        loop {
            let parsed = Message::parse(&buf).map_err(|e| format!("request stream: {e}"))?;
            let Some((msg, used)) = parsed else { break };
            buf.drain(..used);
            self.on_request_message(ep, id, msg)?;
            if self.is_closed() || self.req(id).is_none() {
                if fin {
                    self.read_ended(id);
                }
                return Ok(());
            }
        }
        if let Some(r) = self.req_mut(id) {
            r.inbuf = buf;
        }
        if fin {
            self.set_read_over(id);
            self.request_gone(ep, id, false);
        }
        Ok(())
    }

    /// Records that the peer's end of a stream is over, keeping the stream.
    pub(super) fn set_read_over(&mut self, id: StreamId) {
        if let Some(st) = self.streams.get_mut(&id) {
            st.read_over = true;
        }
    }

    /// The peer ended its side of a request stream.
    pub(super) fn request_gone(&mut self, ep: &mut Endpoint, id: StreamId, reset: bool) {
        let Some(r) = self.req(id) else {
            return;
        };
        let rid = r.request_id;
        // The subscriber can end its side of a FETCH once it is sent; only
        // a reset cancels it. The publisher can end its side after
        // FETCH_OK while the objects are still coming.
        let keep = !reset
            && (r.kind == ReqKind::TrackStatusAsked && !r.answered
                || r.kind == ReqKind::Fetched
                || (r.kind == ReqKind::Fetch
                    && r.answered
                    && rid.is_some_and(|r| self.fetches_in.contains_key(&r))));
        if keep {
            if let Some(r) = self.req_mut(id) {
                r.done |= r.kind == ReqKind::Fetch;
            }
            return;
        }
        let r = self.remove_request(id).expect("request");
        // Our side ends too: a cancel is answered with a reset, a FIN with
        // what is queued and then a FIN.
        if reset {
            let _ = self.reset_stream(ep, id, reset_code::CANCELLED);
        } else {
            self.finish(ep, id);
        }
        let Some(rid) = rid else { return };
        if r.kind == ReqKind::Fetch {
            self.discard_incoming_fetch(ep, rid);
        }
        if r.kind == ReqKind::Fetched {
            if let Some(stream) = self.fetches_out.remove(&rid) {
                let _ = self.reset_stream(ep, stream, reset_code::CANCELLED);
            }
        }
        let ev = match r.kind {
            ReqKind::Subscribed | ReqKind::Publish => {
                SessionEvent::Unsubscribed { request_id: rid }
            }
            ReqKind::NamespacePublished => SessionEvent::NamespaceDone { request_id: rid },
            _ => SessionEvent::RequestClosed { request_id: rid },
        };
        // A FETCH data FIN can arrive before the publisher answers. In
        // that order, FetchDone ended the data, but the application still
        // needs to know that FETCH_OK will never arrive.
        if !r.done || (r.kind == ReqKind::Fetch && !r.answered) {
            self.events.push_back(ev);
        }
        self.forget_alias(rid);
        self.release_held();
    }

    pub(super) fn on_request_message(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        msg: Message,
    ) -> Result<(), String> {
        let opening = self.req(id).expect("request").kind == ReqKind::Unknown;
        if opening && !msg.is_request() {
            return Err(format!("{} opened a request stream", msg.name()));
        }
        if let Some(rid) = msg.request_id() {
            if rid % 2 == self.next_request_id % 2 || !self.peer_request_ids.insert(rid) {
                self.fail(
                    ep,
                    self.now.expect("handling transport event"),
                    close_code::INVALID_REQUEST_ID,
                    "invalid peer request id parity or duplicate id",
                );
                return Ok(());
            }
        }
        let req = request_mut(&mut self.streams, id).expect("request");
        if opening {
            let rid = msg.request_id().expect("request message");
            req.request_id = Some(rid);
            self.by_request.insert(rid, id);
            let (kind, ev) = match msg {
                Message::Subscribe(Subscribe {
                    request_id,
                    namespace,
                    name,
                    params,
                }) => (
                    ReqKind::Subscribed,
                    SessionEvent::SubscribeRequested {
                        request_id,
                        namespace,
                        name,
                        params,
                    },
                ),
                Message::PublishNamespace(PublishNamespace {
                    request_id,
                    namespace,
                    params,
                }) => (
                    ReqKind::NamespacePublished,
                    SessionEvent::NamespacePublished {
                        request_id,
                        namespace,
                        params,
                    },
                ),
                Message::Publish(Publish {
                    request_id,
                    namespace,
                    name,
                    track_alias,
                    params,
                    track_properties,
                }) => {
                    self.aliases.insert(track_alias, request_id);
                    (
                        ReqKind::PublishReceived,
                        SessionEvent::PublishRequested {
                            request_id,
                            namespace,
                            name,
                            track_alias,
                            params,
                            track_properties,
                        },
                    )
                }
                Message::SubscribeNamespace(SubscribeNamespace {
                    request_id,
                    prefix,
                    params,
                }) => (
                    ReqKind::NamespaceSubscribed,
                    SessionEvent::NamespaceSubscribeRequested {
                        request_id,
                        prefix,
                        params,
                    },
                ),
                Message::SubscribeTracks(SubscribeTracks {
                    request_id,
                    prefix,
                    params,
                }) => (
                    ReqKind::TracksSubscribed,
                    SessionEvent::TracksSubscribeRequested {
                        request_id,
                        prefix,
                        params,
                    },
                ),
                Message::TrackStatus(TrackStatus {
                    request_id,
                    namespace,
                    name,
                    params,
                }) => (
                    ReqKind::TrackStatusAsked,
                    SessionEvent::TrackStatusRequested {
                        request_id,
                        namespace,
                        name,
                        params,
                    },
                ),
                Message::Fetch(Fetch {
                    request_id,
                    kind,
                    params,
                }) => (
                    ReqKind::Fetched,
                    SessionEvent::FetchRequested {
                        request_id,
                        kind,
                        params,
                    },
                ),
                _ => {
                    // Anything else that opens a request is not served
                    // here: refused, and the stream drained to its end.
                    self.answer_error(
                        ep,
                        id,
                        request_error::NOT_SUPPORTED,
                        "not supported by moqqy",
                    );
                    self.remove_request(id);
                    return Ok(());
                }
            };
            let req = request_mut(&mut self.streams, id).expect("request");
            req.kind = kind;
            self.events.push_back(ev);
            return Ok(());
        }

        let rid = req.request_id.expect("known request");
        let kind = req.kind;
        let answered = req.answered;
        if let Message::RequestUpdate(update) = &msg {
            if !answered
                || req.done
                || !matches!(
                    kind,
                    ReqKind::Subscribed
                        | ReqKind::Publish
                        | ReqKind::PublishReceived
                        | ReqKind::Fetched
                        | ReqKind::NamespacePublished
                        | ReqKind::NamespaceSubscribed
                        | ReqKind::TracksSubscribed
                )
            {
                return Err("REQUEST_UPDATE on an ineligible request stream".into());
            }
            if update
                .params
                .get_int(param::FORWARD)
                .is_some_and(|value| value > 1)
            {
                return Err("invalid update forwarding state".into());
            }
            req.incoming_updates.push_back(update.request_id);
            self.events.push_back(SessionEvent::RequestUpdate {
                request_id: rid,
                update_id: update.request_id,
                params: update.params.clone(),
            });
            return Ok(());
        }
        if answered && !req.done && !req.outgoing_updates.is_empty() {
            let update_id = req.outgoing_updates[0];
            let event = match &msg {
                Message::RequestOk(ok) if ok.track_properties.is_empty() => {
                    Some(SessionEvent::UpdateOk {
                        request_id: rid,
                        update_id,
                        params: ok.params.clone(),
                    })
                }
                Message::RequestOk(_) => return Err("track properties in update response".into()),
                Message::RequestError(error) => Some(SessionEvent::UpdateError {
                    request_id: rid,
                    update_id,
                    code: error.error_code,
                    reason: error.reason.0.clone(),
                }),
                _ => None,
            };
            if let Some(event) = event {
                req.outgoing_updates.pop_front();
                if matches!(event, SessionEvent::UpdateError { .. }) {
                    req.outgoing_updates.clear();
                }
                self.events.push_back(event);
                return Ok(());
            }
        }
        let ev = match (kind, msg) {
            (
                ReqKind::Subscribe,
                Message::SubscribeOk(SubscribeOk {
                    track_alias,
                    params,
                    track_properties,
                }),
            ) if !answered => {
                self.aliases.insert(track_alias, rid);
                SessionEvent::SubscribeOk {
                    request_id: rid,
                    track_alias,
                    params,
                    track_properties,
                }
            }
            // Draft-18 makes PUBLISH_OK an alias of REQUEST_OK: take either.
            (ReqKind::Publish, Message::PublishOk(PublishOk { params }))
            | (ReqKind::Publish, Message::RequestOk(RequestOk { params, .. }))
                if !answered =>
            {
                SessionEvent::PublishOk {
                    request_id: rid,
                    params,
                }
            }
            (
                ReqKind::Fetch,
                Message::FetchOk(FetchOk {
                    end_of_track,
                    end_location,
                    params,
                    track_properties,
                }),
            ) if !answered => SessionEvent::FetchOk {
                request_id: rid,
                end_of_track,
                end_location,
                params,
                track_properties,
            },
            (
                ReqKind::PublishNamespace
                | ReqKind::SubscribeNamespace
                | ReqKind::SubscribeTracks
                | ReqKind::TrackStatus,
                Message::RequestOk(RequestOk {
                    params,
                    track_properties,
                }),
            ) if !answered => SessionEvent::RequestOk {
                request_id: rid,
                params,
                track_properties,
            },
            (
                ReqKind::Subscribe
                | ReqKind::Publish
                | ReqKind::PublishNamespace
                | ReqKind::SubscribeNamespace
                | ReqKind::SubscribeTracks
                | ReqKind::TrackStatus
                | ReqKind::Fetch,
                Message::RequestError(RequestError {
                    error_code,
                    retry_interval,
                    reason,
                }),
            ) if !answered => SessionEvent::RequestError {
                request_id: rid,
                code: error_code,
                retry_interval,
                reason: reason.0,
            },
            // A subscription ends with PUBLISH_DONE whether it began with
            // our SUBSCRIBE or the peer's PUBLISH.
            (
                ReqKind::Subscribe | ReqKind::PublishReceived,
                Message::PublishDone(PublishDone {
                    status_code,
                    stream_count,
                    reason,
                }),
            ) => SessionEvent::PublishDone {
                request_id: rid,
                status_code,
                stream_count,
                reason: reason.0,
            },
            // The subscriber can cancel a PUBLISH it accepted, as it can a
            // SUBSCRIBE.
            (ReqKind::Subscribed | ReqKind::Publish, Message::Unsubscribe) => {
                SessionEvent::Unsubscribed { request_id: rid }
            }
            (ReqKind::NamespacePublished, Message::PublishNamespaceDone) => {
                SessionEvent::NamespaceDone { request_id: rid }
            }
            (ReqKind::SubscribeNamespace, Message::Namespace(n)) => {
                self.events.push_back(SessionEvent::NamespaceAdded {
                    request_id: rid,
                    suffix: n.suffix,
                });
                return Ok(());
            }
            (ReqKind::SubscribeNamespace, Message::NamespaceDone(n)) => {
                self.events.push_back(SessionEvent::NamespaceRemoved {
                    request_id: rid,
                    suffix: n.suffix,
                });
                return Ok(());
            }
            (ReqKind::SubscribeTracks, Message::PublishBlocked(b)) => {
                self.events.push_back(SessionEvent::PublishBlocked {
                    request_id: rid,
                    suffix: b.suffix,
                    name: b.name,
                });
                return Ok(());
            }
            (_, m) => return Err(format!("unexpected {} on a request stream", m.name())),
        };
        let ends = matches!(
            ev,
            SessionEvent::RequestError { .. }
                | SessionEvent::PublishDone { .. }
                | SessionEvent::Unsubscribed { .. }
                | SessionEvent::NamespaceDone { .. }
        ) || kind == ReqKind::TrackStatus;
        let mut fetch_over = false;
        self.mark_answered(id);
        if let Some(r) = self.req_mut(id) {
            r.done |= ends;
            // FETCH_OK after the objects have all come: nothing more to say.
            fetch_over = kind == ReqKind::Fetch && r.done && !ends;
        }
        if ends && kind == ReqKind::Fetch {
            // Objects already on their way are dropped with the request.
            self.discard_incoming_fetch(ep, rid);
        }
        if fetch_over {
            self.finish(ep, id);
        }
        // PUBLISH_DONE can overtake the data it counts: hold it until the
        // subscription's streams have arrived and ended.
        let held = match &ev {
            SessionEvent::PublishDone { stream_count, .. } => self
                .aliases
                .iter()
                .find(|(_, v)| **v == rid)
                .map(|(a, _)| *a)
                .filter(|a| self.streams_pending(*a, *stream_count))
                .map(|a| (a, *stream_count)),
            _ => None,
        };
        match held {
            Some((track_alias, stream_count)) => self.pending_done.push(PendingDone {
                request_id: rid,
                track_alias,
                stream_count,
                event: ev,
                deadline: self.now.map(|t| t + DONE_GRACE),
            }),
            None => self.events.push_back(ev),
        }
        // Objects that overtook SUBSCRIBE_OK follow it.
        self.release_held();
        if ends {
            // Close our side too; the request is over.
            self.finish(ep, id);
        }
        Ok(())
    }
}
