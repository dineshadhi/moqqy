//! The session's stream table: what each QUIC stream carries, what is
//! queued on it, and the one place a stream is forgotten.

use super::*;

/// One QUIC stream of the session: what it carries, what is queued on it,
/// and whether each direction is over.
///
/// Every stream lives in [`Session::streams`] from when it opens until
/// both directions are over, and is forgotten in one place
/// ([`Session::retire`]). When the application is done with a stream whose
/// peer has not ended its side, the stream becomes [`StreamKind::Done`]
/// and what still arrives is read and dropped: QUIC frees a stream, and
/// gives the peer its stream credit back, only once both ends are read.
#[derive(Debug)]
pub(super) struct Stream {
    pub(super) kind: StreamKind,
    pub(super) out: OutBuf,
    /// Nothing more will be read: the peer's end was read or reset, we
    /// stopped it, or the stream is one we only send on.
    pub(super) read_over: bool,
    /// Nothing more will be written: our FIN went out, we reset it, the
    /// peer stopped it, or the stream is one the peer only sends on.
    pub(super) write_over: bool,
}

impl Stream {
    pub(super) fn new(id: StreamId, kind: StreamKind, local: bool) -> Stream {
        Stream {
            kind,
            out: OutBuf::default(),
            read_over: id.is_uni() && local,
            write_over: id.is_uni() && !local,
        }
    }
}

#[derive(Debug)]
pub(super) enum StreamKind {
    /// A peer unidirectional stream whose type has not arrived: the bytes
    /// so far.
    Unclassified(Vec<u8>),
    /// The peer's control stream, with bytes not parsed yet.
    ControlIn(Vec<u8>),
    /// Our control stream.
    ControlOut,
    /// A request stream, ours or the peer's.
    Request(Box<ReqStream>),
    /// An incoming subgroup or FETCH response stream.
    DataIn(Box<InData>),
    /// A subgroup stream of ours.
    SubgroupOut(SubgroupEncoder),
    /// The response stream of a FETCH from the peer.
    FetchOut(FetchRecordEncoder),
    /// The session is done with it; it waits for both ends to be over.
    Done,
}

/// Bytes queued on one stream, kept as the chunks they were sent in so a
/// partial write never moves the rest of the queue.
#[derive(Debug, Default)]
pub(super) struct OutBuf {
    pub(super) chunks: VecDeque<Bytes>,
    pub(super) len: usize,
    pub(super) fin: bool,
}

/// The incoming data stream `id`, if it is one. A free function so that
/// it borrows only the stream table.
pub(super) fn data_in(
    streams: &mut HashMap<StreamId, Stream>,
    id: StreamId,
) -> Option<&mut InData> {
    match &mut streams.get_mut(&id)?.kind {
        StreamKind::DataIn(d) => Some(d),
        _ => None,
    }
}

/// The request on stream `id`, if it carries one; see [`data_in`].
pub(super) fn request_mut(
    streams: &mut HashMap<StreamId, Stream>,
    id: StreamId,
) -> Option<&mut ReqStream> {
    match &mut streams.get_mut(&id)?.kind {
        StreamKind::Request(r) => Some(r),
        _ => None,
    }
}

impl Session {
    // ---------------------------------------------------------------
    // Output plumbing
    // ---------------------------------------------------------------

    // Each queued slice counts against both its stream and the session,
    // even when Bytes shares the underlying allocation with other clients.
    // A short write releases only its accepted prefix. A reset releases
    // the remaining length exactly once through discard_output. FIN has
    // no byte cost but must survive a blocked write, including empty FIN.
    pub(super) fn queue_output(&mut self, id: StreamId, data: Bytes, fin: bool) {
        let Some(st) = self.streams.get_mut(&id) else {
            return;
        };
        if st.write_over {
            return;
        }
        let o = &mut st.out;
        if !data.is_empty() {
            self.out_bytes += data.len();
            o.len += data.len();
            o.chunks.push_back(data);
        }
        o.fin |= fin;
    }

    /// Drops what is queued on a stream; nothing more will be written.
    pub(super) fn discard_output(&mut self, id: StreamId) {
        if let Some(st) = self.streams.get_mut(&id) {
            let o = std::mem::take(&mut st.out);
            self.out_bytes -= o.len;
            st.write_over = true;
        }
    }

    pub(super) fn send(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        data: impl Into<Bytes>,
        fin: bool,
    ) {
        self.queue_output(id, data.into(), fin);
        self.flush(ep, id);
    }

    pub(super) fn finish(&mut self, ep: &mut Endpoint, id: StreamId) {
        self.send(ep, id, Bytes::new(), true);
    }

    pub(super) fn flush(&mut self, ep: &mut Endpoint, id: StreamId) {
        let Some(st) = self.streams.get_mut(&id) else {
            return;
        };
        let o = &mut st.out;
        loop {
            // FIN rides on the write that carries the last byte.
            let fin = o.fin && o.chunks.len() == 1;
            let Some(chunk) = o.chunks.front_mut() else {
                break;
            };
            match self.transport.write(ep, id, chunk, fin) {
                Ok(0) => return,
                Ok(n) => {
                    self.out_bytes -= n;
                    o.len -= n;
                    if n < chunk.len() {
                        chunk.advance(n);
                        return;
                    }
                    o.chunks.pop_front();
                    if fin {
                        self.discard_output(id);
                        self.retire(id);
                        return;
                    }
                }
                Err(_) => {
                    self.discard_output(id);
                    self.retire(id);
                    return;
                }
            }
        }
        if o.fin {
            let _ = self.transport.finish(ep, id);
            self.discard_output(id);
            self.retire(id);
        }
    }

    /// Opens a stream of ours and records it.
    pub(super) fn open(
        &mut self,
        ep: &mut Endpoint,
        dir: Dir,
        kind: StreamKind,
    ) -> Result<StreamId, SessionError> {
        let id = self
            .transport
            .open_stream(ep, dir)?
            .ok_or(SessionError::StreamLimit)?;
        self.streams.insert(id, Stream::new(id, kind, true));
        Ok(id)
    }

    /// Forgets a stream once both of its directions are over. The one place
    /// a stream leaves the session.
    pub(super) fn retire(&mut self, id: StreamId) {
        if self
            .streams
            .get(&id)
            .is_some_and(|st| st.read_over && st.write_over)
        {
            self.streams.remove(&id);
            self.transport.forget(id);
        }
    }

    /// Our side of a stream is abandoned (RESET_STREAM).
    pub(super) fn reset_stream(
        &mut self,
        ep: &mut Endpoint,
        id: StreamId,
        code: u64,
    ) -> Result<(), TransportError> {
        self.discard_output(id);
        let r = self.transport.reset(ep, id, code);
        self.retire(id);
        r
    }

    /// The peer's side of a stream is no longer wanted (STOP_SENDING).
    /// Whatever already came is still read and dropped.
    pub(super) fn stop_stream(&mut self, ep: &mut Endpoint, id: StreamId, code: u64) {
        let _ = self.transport.stop(ep, id, code);
        self.read_ended(id);
    }

    /// The request on stream `id`.
    pub(super) fn req(&self, id: StreamId) -> Option<&ReqStream> {
        match &self.streams.get(&id)?.kind {
            StreamKind::Request(r) => Some(r),
            _ => None,
        }
    }

    pub(super) fn req_mut(&mut self, id: StreamId) -> Option<&mut ReqStream> {
        match &mut self.streams.get_mut(&id)?.kind {
            StreamKind::Request(r) => Some(r),
            _ => None,
        }
    }

    /// Records that a request was answered, either way.
    pub(super) fn mark_answered(&mut self, id: StreamId) {
        let Some(r) = self.req_mut(id) else { return };
        let was = r.answered;
        r.answered = true;
        if !was && r.kind == ReqKind::Subscribe {
            self.unanswered_subscribes -= 1;
        }
    }

    /// Forgets the request on stream `id`. The stream itself stays until
    /// both of its ends are over.
    pub(super) fn remove_request(&mut self, id: StreamId) -> Option<ReqStream> {
        let st = self.streams.get_mut(&id)?;
        if !matches!(st.kind, StreamKind::Request(_)) {
            return None;
        }
        let StreamKind::Request(r) = std::mem::replace(&mut st.kind, StreamKind::Done) else {
            unreachable!()
        };
        if r.kind == ReqKind::Subscribe && !r.answered {
            self.unanswered_subscribes -= 1;
        }
        if let Some(rid) = r.request_id {
            if self.by_request.get(&rid) == Some(&id) {
                self.by_request.remove(&rid);
            }
        }
        self.retire(id);
        Some(*r)
    }

    /// How many streams the session keeps state for, its control streams
    /// included. For tests that check nothing is left behind.
    #[doc(hidden)]
    pub fn tracked_streams(&self) -> usize {
        self.streams.len()
    }

    /// Bytes queued on a stream and not yet accepted by the transport.
    pub fn buffered(&self, id: StreamId) -> usize {
        self.streams.get(&id).map_or(0, |st| st.out.len)
    }

    /// Total bytes queued across all streams and not yet accepted by the transport.
    pub fn buffered_total(&self) -> usize {
        self.out_bytes
    }
}
