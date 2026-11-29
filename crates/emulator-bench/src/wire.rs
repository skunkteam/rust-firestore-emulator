//! Uncompressed in-process gRPC wire client, frame parsers, and `Listen` stream handle.
//!
//! Workloads drive [`emulator_grpc::service`] directly over a `tower::Service` boundary with
//! zero-allocation response draining ([`invoke_raw`]), streaming protobuf decoding
//! ([`invoke_raw_decode_stream`]), and low-overhead control-frame tracking
//! ([`RawListenHandle`]).

use std::{convert::Infallible, fmt, hint::black_box, time::Duration};

use bytes::Bytes;
use emulator_database::FirestoreProject;
use googleapis::google::{
    firestore::v1::{ListenRequest, TargetChange, target_change::TargetChangeType},
    protobuf::Timestamp,
};
use http::{HeaderMap, Method, Request, Response};
use http_body_util::{BodyExt, Full, StreamBody};
use prost::Message;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Code, Status, body::Body};
use tower::{Service, ServiceExt, util::BoxCloneSyncService};

/// Cloned in-process `tower::Service` wrapping [`emulator_grpc::service`].
pub type GrpcService = BoxCloneSyncService<Request<Body>, Response<Body>, Infallible>;

/// Pre-encoded gRPC unary or server-streaming request targeting a specific RPC path.
#[derive(Clone, Debug)]
pub struct RawRequest {
    /// Full gRPC method path (e.g. `"/google.firestore.v1.Firestore/Commit"`).
    pub path:  &'static str,
    /// Length-prefixed 5-byte gRPC frame (`[0x00, u32_be_len, ...protobuf]`).
    pub frame: Bytes,
}

impl RawRequest {
    /// Encodes `msg` into an uncompressed gRPC length-prefixed frame for `path`.
    #[must_use]
    pub fn new<M: Message>(path: &'static str, msg: &M) -> Self {
        Self {
            path,
            frame: encode_grpc_frame(msg),
        }
    }

    /// Wraps an already-encoded gRPC frame for `path`.
    #[must_use]
    pub const fn from_frame(path: &'static str, frame: Bytes) -> Self {
        Self { path, frame }
    }
}

/// Summary of an uncompressed gRPC response drained without buffering full document payloads.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct RawResponseSummary {
    /// Number of gRPC message frames observed on the stream.
    pub frame_count: usize,
    /// Total uncompressed protobuf message payload bytes across all frames.
    pub body_bytes:  usize,
}

/// Reset counters observed on a `Listen` stream.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Default)]
pub struct ListenCounts {
    /// Number of `TargetChange(Reset)` events before initial `Current` / `NoChange`.
    pub init_reset_count:      u64,
    /// Number of `TargetChange(Reset)` events after initial `Current` / `NoChange`.
    pub post_init_reset_count: u64,
}

/// Ergonomic cloneable gRPC wire client backed by an in-process [`emulator_grpc::service`].
#[derive(Clone, Debug)]
pub struct BenchClient {
    service: GrpcService,
}

impl BenchClient {
    /// Constructs a client bound to `project` via uncompressed in-process `tower::Service`.
    #[must_use]
    pub fn new(project: &'static FirestoreProject) -> Self {
        Self {
            service: grpc_service(project),
        }
    }

    /// Returns a cloned handle to the underlying `tower::Service`.
    #[must_use]
    pub fn service(&self) -> GrpcService {
        self.service.clone()
    }

    /// Issues an uncompressed gRPC request and drains frames into `std::hint::black_box`.
    ///
    /// # Errors
    ///
    /// Returns a [`tonic::Status`] on dispatch failure, invalid framing, missing `grpc-status`,
    /// or non-`OK` gRPC status.
    pub async fn invoke_raw(&self, req: &RawRequest) -> Result<RawResponseSummary, Status> {
        invoke_raw(self.service.clone(), req).await
    }

    /// Issues an uncompressed gRPC request and maps non-OK statuses into a descriptive error
    /// string.
    ///
    /// # Errors
    ///
    /// Returns a formatted error string if [`invoke_raw`] returns a non-`OK` [`tonic::Status`].
    pub async fn invoke_raw_ok(&self, req: &RawRequest) -> Result<RawResponseSummary, String> {
        invoke_raw_ok(self.service.clone(), req).await
    }

    /// Issues an uncompressed gRPC request and decodes its single response message.
    ///
    /// # Errors
    ///
    /// Returns a [`tonic::Status`] if the RPC fails, emits `!= 1` frame, or protobuf decoding
    /// fails.
    pub async fn invoke_raw_decode<R: Message + Default>(
        &self,
        req: &RawRequest,
    ) -> Result<R, Status> {
        invoke_raw_decode(self.service.clone(), req).await
    }

    /// Issues an uncompressed gRPC server-streaming request and decodes all response messages.
    ///
    /// # Errors
    ///
    /// Returns a [`tonic::Status`] if the RPC fails, frame headers are invalid/truncated, or
    /// protobuf decoding fails.
    pub async fn invoke_raw_decode_stream<R: Message + Default>(
        &self,
        req: &RawRequest,
    ) -> Result<Vec<R>, Status> {
        invoke_raw_decode_stream(self.service.clone(), req).await
    }

    /// Opens an uncompressed bidirectional `Listen` stream.
    ///
    /// # Errors
    ///
    /// Returns a [`tonic::Status`] if the `Listen` HTTP request fails or initial headers report an
    /// error status.
    pub async fn open_listen(&self) -> Result<RawListenHandle, Status> {
        open_raw_listen(self.service.clone()).await
    }

    /// Opens a `Listen` stream and immediately sends `initial_frame` (e.g. pre-encoded
    /// `AddTarget`).
    ///
    /// # Errors
    ///
    /// Returns an error string if opening the stream or sending `initial_frame` fails.
    pub async fn open_listen_with_frame(
        &self,
        initial_frame: Bytes,
    ) -> Result<RawListenHandle, String> {
        let handle = self
            .open_listen()
            .await
            .map_err(|status| format!("failed to open Listen stream: {status}"))?;
        handle.send_frame(initial_frame).await?;
        Ok(handle)
    }
}

/// Wraps [`emulator_grpc::service`] in a cloneable, `Sync` `tower::Service`.
#[must_use]
pub fn grpc_service(project: &'static FirestoreProject) -> GrpcService {
    BoxCloneSyncService::new(emulator_grpc::service(project))
}

/// Encodes `msg` into a 5-byte uncompressed gRPC frame (`[0x00, u32_be_len, ...protobuf]`).
///
/// # Panics
///
/// Panics if `msg.encoded_len()` exceeds `u32::MAX` bytes.
#[must_use]
pub fn encode_grpc_frame<M: Message>(msg: &M) -> Bytes {
    let payload_len = msg.encoded_len();
    let len_u32 = u32::try_from(payload_len).expect("gRPC message exceeds u32::MAX bytes");
    let mut buf = Vec::with_capacity(5 + payload_len);
    buf.push(0x00);
    buf.extend_from_slice(&len_u32.to_be_bytes());
    msg.encode(&mut buf)
        .expect("Vec with preallocated capacity cannot fail Prost encoding");
    Bytes::from(buf)
}

/// Sends an uncompressed gRPC request over `service`, drains response frames into `black_box`
/// without buffering payloads, and maps `grpc-status` headers/trailers to [`tonic::Status`].
///
/// # Errors
///
/// Returns a [`tonic::Status`] on HTTP/tower dispatch errors, compressed or truncated frames,
/// missing `grpc-status`, or non-`OK` status codes.
pub async fn invoke_raw<S>(service: S, req: &RawRequest) -> Result<RawResponseSummary, Status>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Error: fmt::Display,
{
    let mut parser = RawFrameParser::default();
    drive_unary_response_stream(service, req, |chunk| parser.push_chunk(chunk)).await?;
    parser.finish()
}

/// Convenience wrapper around [`invoke_raw`] converting [`tonic::Status`] into `String`.
///
/// # Errors
///
/// Returns a formatted error string containing `req.path` and the underlying [`tonic::Status`].
pub async fn invoke_raw_ok<S>(service: S, req: &RawRequest) -> Result<RawResponseSummary, String>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Error: fmt::Display,
{
    invoke_raw(service, req)
        .await
        .map_err(|status| format!("gRPC {} failed: {status}", req.path))
}

/// Sends an uncompressed unary gRPC request and decodes the single response message `R`.
///
/// # Errors
///
/// Returns a [`tonic::Status`] if streaming fails, the response frame count is not `1`, or `R`
/// fails protobuf decoding.
pub async fn invoke_raw_decode<S, R>(service: S, req: &RawRequest) -> Result<R, Status>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Error: fmt::Display,
    R: Message + Default,
{
    let mut items = invoke_raw_decode_stream::<S, R>(service, req).await?;
    if items.len() != 1 {
        return Err(Status::internal(format!(
            "expected 1 gRPC response frame for {}, got {}",
            req.path,
            items.len()
        )));
    }
    items
        .pop()
        .ok_or_else(|| Status::internal(format!("missing decoded frame for {}", req.path)))
}

/// Sends an uncompressed gRPC request and decodes all streamed response messages into `Vec<R>`.
///
/// # Errors
///
/// Returns a [`tonic::Status`] on dispatch failure, invalid/truncated gRPC frames, missing or
/// non-`OK` `grpc-status`, or protobuf decoding failure.
pub async fn invoke_raw_decode_stream<S, R>(service: S, req: &RawRequest) -> Result<Vec<R>, Status>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Error: fmt::Display,
    R: Message + Default,
{
    let mut decoder = GrpcFrameDecoder::default();
    let mut messages = Vec::new();
    drive_unary_response_stream(service, req, |chunk| {
        decoder.push_chunk(chunk, |payload| {
            let decoded = R::decode(payload)
                .map_err(|err| Status::internal(format!("failed to decode {}: {err}", req.path)))?;
            messages.push(decoded);
            Ok(())
        })
    })
    .await?;
    decoder.finish()?;
    Ok(messages)
}

async fn drive_unary_response_stream<S, F>(
    service: S,
    req: &RawRequest,
    mut on_chunk: F,
) -> Result<(), Status>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Error: fmt::Display,
    F: FnMut(&[u8]) -> Result<(), Status>,
{
    let resp = dispatch_unary_request(service, req).await?;
    let mut saw_status = check_initial_response(&resp)?;

    let mut body = resp.into_body();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res
            .map_err(|err| Status::internal(format!("gRPC response body error: {err}")))?;
        match frame.into_data() {
            Ok(chunk) => on_chunk(&chunk)?,
            Err(frame) => {
                if let Ok(trailers) = frame.into_trailers()
                    && let Some(status_res) = extract_grpc_status(&trailers)?
                {
                    saw_status = true;
                    status_res?;
                }
            }
        }
    }

    if !saw_status {
        return Err(Status::internal(format!(
            "gRPC response for {} ended without grpc-status",
            req.path
        )));
    }
    Ok(())
}

#[derive(Clone, Debug, Default)]
struct ListenState {
    counts: ListenCounts,
    latest_read_time: Option<Timestamp>,
    stream_error: Option<Status>,
    eof: bool,
}

#[derive(Clone, PartialEq, Message)]
struct ListenControlFrame {
    #[prost(message, optional, tag = "2")]
    target_change: Option<TargetChange>,
}

/// Active bidirectional `/google.firestore.v1.Firestore/Listen` handle backed by a background
/// frame-draining task that skips `DocumentChange` allocations via `ListenControlFrame`.
#[derive(Debug)]
pub struct RawListenHandle {
    req_tx: Option<mpsc::Sender<Bytes>>,
    state_rx: watch::Receiver<ListenState>,
    collector_task: Option<JoinHandle<()>>,
}

impl RawListenHandle {
    /// Sends an already-encoded gRPC [`ListenRequest`] frame on the outbound request stream.
    ///
    /// # Errors
    ///
    /// Returns an error string if the outbound request channel is closed or already taken.
    pub async fn send_frame(&self, frame: Bytes) -> Result<(), String> {
        let tx = self
            .req_tx
            .as_ref()
            .ok_or_else(|| "listen request stream is already closed".to_owned())?;
        tx.send(frame)
            .await
            .map_err(|_| "listen stream closed while sending request frame".to_owned())
    }

    /// Encodes and sends a [`ListenRequest`] on the outbound request stream.
    ///
    /// # Errors
    ///
    /// Returns an error string if sending the encoded frame fails.
    pub async fn send_request(&self, req: &ListenRequest) -> Result<(), String> {
        self.send_frame(encode_grpc_frame(req)).await
    }

    /// Waits without an internal timer until the initial `TargetChange(NoChange)` `read_time`
    /// arrives.
    ///
    /// Callers waiting across many handles should wrap a batch of these futures in one outer
    /// `tokio::time::timeout`.
    ///
    /// # Errors
    ///
    /// Returns an error immediately on stream errors, premature clean EOF, or collector task
    /// shutdown.
    pub async fn wait_until_initial(&self) -> Result<Timestamp, String> {
        self.wait_until(|s| s.latest_read_time).await
    }

    /// Waits without an internal timer until a `TargetChange(NoChange)` reports
    /// `read_time >= min_ts`.
    ///
    /// # Errors
    ///
    /// Returns an error immediately on stream errors, premature clean EOF, or collector task
    /// shutdown.
    pub async fn wait_until_read_time(&self, min_ts: &Timestamp) -> Result<(), String> {
        self.wait_until(|s| s.latest_read_time.filter(|rt| rt >= min_ts).map(|_| ()))
            .await
    }

    /// Waits up to `timeout` until the initial `TargetChange(NoChange)` `read_time` arrives.
    ///
    /// # Errors
    ///
    /// Returns an error on timeout, stream errors, premature clean EOF, or collector task shutdown.
    pub async fn wait_for_initial(&self, timeout: Duration) -> Result<Timestamp, String> {
        tokio::time::timeout(timeout, self.wait_until_initial())
            .await
            .map_err(|_| self.format_timeout_error(timeout))?
    }

    /// Waits up to `timeout` until a `TargetChange(NoChange)` reports `read_time >= min_ts`,
    /// failing immediately on stream error or EOF.
    ///
    /// # Errors
    ///
    /// Returns an error on timeout, stream errors, premature clean EOF, or collector task shutdown.
    pub async fn wait_for_read_time(
        &self,
        min_ts: &Timestamp,
        timeout: Duration,
    ) -> Result<(), String> {
        tokio::time::timeout(timeout, self.wait_until_read_time(min_ts))
            .await
            .map_err(|_| self.format_timeout_error(timeout))?
    }

    /// Formats a diagnostic timeout error string capturing the latest stream state.
    #[must_use]
    pub fn format_timeout_error(&self, timeout: Duration) -> String {
        let state = self.state_rx.borrow();
        format!(
            "timed out after {timeout:?} waiting on listen stream (latest_read_time={:?}, eof={}, \
             err={:?})",
            state.latest_read_time, state.eof, state.stream_error
        )
    }

    async fn wait_until<T>(
        &self,
        mut pred: impl FnMut(&ListenState) -> Option<T>,
    ) -> Result<T, String> {
        let mut rx = self.state_rx.clone();
        loop {
            {
                let state = rx.borrow_and_update();
                if let Some(status) = &state.stream_error {
                    return Err(format!("listen stream error: {status}"));
                }
                if let Some(value) = pred(&state) {
                    return Ok(value);
                }
                if state.eof {
                    return Err("listen stream closed cleanly before expected read_time".to_owned());
                }
            }
            if rx.changed().await.is_err() {
                return Err("listen collector stopped before expected read_time".to_owned());
            }
        }
    }

    /// Returns the latest observed reset counts.
    #[must_use]
    pub fn counts(&self) -> ListenCounts {
        self.state_rx.borrow().counts
    }

    /// Returns the latest `NoChange` `read_time` observed on the stream, if any.
    #[must_use]
    pub fn latest_read_time(&self) -> Option<Timestamp> {
        self.state_rx.borrow().latest_read_time
    }

    /// Closes the outbound request stream and awaits collector EOF before database teardown.
    ///
    /// # Errors
    ///
    /// Returns an error string if the collector task panicked or observed a fatal stream error.
    pub async fn close(mut self) -> Result<ListenCounts, String> {
        self.req_tx.take();
        if let Some(task) = self.collector_task.take() {
            task.await
                .map_err(|err| format!("listen collector task panicked: {err}"))?;
        }
        let state = self.state_rx.borrow();
        if let Some(status) = &state.stream_error {
            return Err(format!("listen stream failed: {status}"));
        }
        Ok(state.counts)
    }
}

impl Drop for RawListenHandle {
    fn drop(&mut self) {
        self.req_tx.take();
        if let Some(task) = self.collector_task.take() {
            task.abort();
        }
    }
}

/// Opens an uncompressed bidirectional `/google.firestore.v1.Firestore/Listen` stream over
/// `service` and spawns its background frame-collector task.
///
/// # Errors
///
/// Returns a [`tonic::Status`] if HTTP request construction fails, tower dispatch fails, or
/// initial response headers indicate an error.
pub async fn open_raw_listen<S>(service: S) -> Result<RawListenHandle, Status>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Error: fmt::Display,
{
    let (req_tx, req_rx) = mpsc::channel::<Bytes>(16);
    let body_stream =
        ReceiverStream::new(req_rx).map(|bytes| Ok::<_, Status>(http_body::Frame::data(bytes)));
    let http_req = Request::builder()
        .method(Method::POST)
        .uri("/google.firestore.v1.Firestore/Listen")
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .header(http::header::TE, "trailers")
        .body(Body::new(StreamBody::new(body_stream)))
        .map_err(|err| Status::internal(format!("invalid Listen HTTP request: {err}")))?;

    let resp = service
        .oneshot(http_req)
        .await
        .map_err(|err| Status::internal(format!("Listen tower dispatch error: {err}")))?;
    let initial_saw_status = check_initial_response(&resp)?;

    let (state_tx, state_rx) = watch::channel(ListenState::default());
    let mut body = resp.into_body();
    let collector_task = tokio::spawn(async move {
        let mut decoder = GrpcFrameDecoder::default();
        let mut saw_status = initial_saw_status;
        let mut initialized = false;
        let mut counts = ListenCounts::default();
        let mut latest_read_time: Option<Timestamp> = None;
        let mut fatal_error: Option<Status> = None;

        'stream: while let Some(frame_res) = body.frame().await {
            let frame = match frame_res {
                Ok(frame) => frame,
                Err(err) => {
                    fatal_error = Some(Status::internal(format!(
                        "Listen response body error: {err}"
                    )));
                    break;
                }
            };

            match frame.into_data() {
                Ok(chunk) => {
                    if let Err(status) = decoder.push_chunk(&chunk, |payload| {
                        let decoded = ListenControlFrame::decode(payload).map_err(|err| {
                            Status::internal(format!("failed to decode ListenControlFrame: {err}"))
                        })?;
                        let Some(tc) = decoded.target_change else {
                            let _ = black_box(payload);
                            return Ok(());
                        };
                        if let Some(cause) = tc.cause {
                            return Err(Status::new(Code::from_i32(cause.code), cause.message));
                        }
                        let change_type = TargetChangeType::try_from(tc.target_change_type)
                            .map_err(|_| {
                                Status::internal(format!(
                                    "unknown TargetChangeType: {}",
                                    tc.target_change_type
                                ))
                            })?;
                        match change_type {
                            TargetChangeType::Reset => {
                                if initialized {
                                    counts.post_init_reset_count += 1;
                                } else {
                                    counts.init_reset_count += 1;
                                }
                            }
                            TargetChangeType::Current => {
                                initialized = true;
                            }
                            TargetChangeType::NoChange if tc.target_ids.is_empty() => {
                                initialized = true;
                                if let Some(rt) = tc.read_time {
                                    latest_read_time = Some(match latest_read_time {
                                        Some(prev) if prev > rt => prev,
                                        _ => rt,
                                    });
                                }
                                state_tx.send_modify(|s| {
                                    s.counts = counts;
                                    s.latest_read_time = latest_read_time;
                                });
                            }
                            TargetChangeType::Add
                            | TargetChangeType::Remove
                            | TargetChangeType::NoChange => {}
                        }
                        Ok(())
                    }) {
                        fatal_error = Some(status);
                        break 'stream;
                    }
                }
                Err(frame) => {
                    if let Ok(trailers) = frame.into_trailers() {
                        match extract_grpc_status(&trailers) {
                            Ok(Some(Ok(()))) => saw_status = true,
                            Ok(Some(Err(status))) => {
                                fatal_error = Some(status);
                                break 'stream;
                            }
                            Ok(None) => {}
                            Err(status) => {
                                fatal_error = Some(status);
                                break 'stream;
                            }
                        }
                    }
                }
            }
        }

        if fatal_error.is_none() {
            if let Err(status) = decoder.finish() {
                fatal_error = Some(status);
            } else if !saw_status {
                fatal_error = Some(Status::internal("Listen stream ended without grpc-status"));
            }
        }

        state_tx.send_modify(|s| {
            s.counts = counts;
            s.latest_read_time = latest_read_time;
            s.stream_error = fatal_error;
            s.eof = true;
        });
    });

    Ok(RawListenHandle {
        req_tx: Some(req_tx),
        state_rx,
        collector_task: Some(collector_task),
    })
}

async fn dispatch_unary_request<S>(service: S, req: &RawRequest) -> Result<Response<Body>, Status>
where
    S: Service<Request<Body>, Response = Response<Body>>,
    S::Error: fmt::Display,
{
    let http_req = Request::builder()
        .method(Method::POST)
        .uri(req.path)
        .header(http::header::CONTENT_TYPE, "application/grpc")
        .header(http::header::TE, "trailers")
        .body(Body::new(Full::new(req.frame.clone())))
        .map_err(|err| Status::internal(format!("invalid gRPC request {}: {err}", req.path)))?;

    service
        .oneshot(http_req)
        .await
        .map_err(|err| Status::internal(format!("tower dispatch error for {}: {err}", req.path)))
}

fn check_initial_response(resp: &Response<Body>) -> Result<bool, Status> {
    if let Some(status_res) = extract_grpc_status(resp.headers())? {
        status_res?;
        return Ok(true);
    }
    if !resp.status().is_success() {
        return Err(Status::unknown(format!(
            "unexpected HTTP status {} without grpc-status",
            resp.status()
        )));
    }
    Ok(false)
}

fn extract_grpc_status(headers: &HeaderMap) -> Result<Option<Result<(), Status>>, Status> {
    let Some(raw_code) = headers.get("grpc-status") else {
        return Ok(None);
    };
    let code_str = raw_code
        .to_str()
        .map_err(|_| Status::internal("non-ASCII grpc-status header"))?;
    let code_num: i32 = code_str
        .trim()
        .parse()
        .map_err(|_| Status::internal(format!("invalid grpc-status integer: {code_str:?}")))?;
    if code_num == 0 {
        return Ok(Some(Ok(())));
    }
    let message = headers
        .get("grpc-message")
        .map(|val| percent_decode_grpc_message(val.as_bytes()))
        .unwrap_or_default();
    Ok(Some(Err(Status::new(Code::from_i32(code_num), message))))
}

fn percent_decode_grpc_message(raw: &[u8]) -> String {
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    while i < raw.len() {
        if raw[i] == b'%'
            && i + 2 < raw.len()
            && let (Some(hi), Some(lo)) = (hex_nibble(raw[i + 1]), hex_nibble(raw[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(raw[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

const fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn parse_grpc_header(buf: &[u8; 5]) -> Result<usize, Status> {
    let flag = buf[0];
    if flag != 0x00 {
        return Err(Status::internal(format!(
            "unexpected compressed or invalid gRPC frame flag: 0x{flag:02x}"
        )));
    }
    let len_u32 = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]);
    usize::try_from(len_u32)
        .map_err(|_| Status::internal("gRPC frame length exceeds platform usize"))
}

/// Zero-buffering streaming gRPC frame parser used by [`invoke_raw`].
enum FrameState {
    Header { buf: [u8; 5], filled: usize },
    Payload { remaining: usize },
}

impl Default for FrameState {
    fn default() -> Self {
        Self::Header {
            buf:    [0; 5],
            filled: 0,
        }
    }
}

#[derive(Default)]
struct RawFrameParser {
    state: FrameState,
    frame_count: usize,
    body_bytes: usize,
}

impl RawFrameParser {
    fn push_chunk(&mut self, mut chunk: &[u8]) -> Result<(), Status> {
        while !chunk.is_empty() {
            match &mut self.state {
                FrameState::Header { buf, filled } => {
                    let take = (5 - *filled).min(chunk.len());
                    buf[*filled..*filled + take].copy_from_slice(&chunk[..take]);
                    *filled += take;
                    chunk = &chunk[take..];
                    if *filled == 5 {
                        let len = parse_grpc_header(buf)?;
                        self.frame_count += 1;
                        self.body_bytes += len;
                        if len == 0 {
                            let _: &[u8] = black_box(&[]);
                            self.state = FrameState::default();
                        } else {
                            self.state = FrameState::Payload { remaining: len };
                        }
                    }
                }
                FrameState::Payload { remaining } => {
                    let take = (*remaining).min(chunk.len());
                    let _ = black_box(&chunk[..take]);
                    *remaining -= take;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        self.state = FrameState::default();
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<RawResponseSummary, Status> {
        match self.state {
            FrameState::Header { filled: 0, .. } => Ok(RawResponseSummary {
                frame_count: self.frame_count,
                body_bytes:  self.body_bytes,
            }),
            FrameState::Header { .. } | FrameState::Payload { .. } => {
                Err(Status::internal("truncated gRPC frame at end of stream"))
            }
        }
    }
}

/// Chunk-safe gRPC frame assembler with zero-copy fast path for contiguous frames.
#[derive(Default)]
struct GrpcFrameDecoder {
    header: [u8; 5],
    header_filled: usize,
    payload_len: Option<usize>,
    payload_buf: Vec<u8>,
}

impl GrpcFrameDecoder {
    fn push_chunk<F>(&mut self, mut chunk: &[u8], mut on_frame: F) -> Result<(), Status>
    where
        F: FnMut(&[u8]) -> Result<(), Status>,
    {
        while !chunk.is_empty() || self.payload_len == Some(0) {
            if let Some(expected) = self.payload_len {
                if self.payload_buf.is_empty() && chunk.len() >= expected {
                    let (frame_bytes, rest) = chunk.split_at(expected);
                    chunk = rest;
                    self.payload_len = None;
                    on_frame(frame_bytes)?;
                } else {
                    let need = expected - self.payload_buf.len();
                    let take = need.min(chunk.len());
                    self.payload_buf.extend_from_slice(&chunk[..take]);
                    chunk = &chunk[take..];
                    if self.payload_buf.len() == expected {
                        self.payload_len = None;
                        let res = on_frame(&self.payload_buf);
                        self.payload_buf.clear();
                        res?;
                    }
                }
            } else {
                if chunk.is_empty() {
                    break;
                }
                let take = (5 - self.header_filled).min(chunk.len());
                self.header[self.header_filled..self.header_filled + take]
                    .copy_from_slice(&chunk[..take]);
                self.header_filled += take;
                chunk = &chunk[take..];
                if self.header_filled == 5 {
                    self.header_filled = 0;
                    self.payload_len = Some(parse_grpc_header(&self.header)?);
                }
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<(), Status> {
        if self.header_filled > 0 || self.payload_len.is_some() {
            return Err(Status::internal("truncated gRPC frame at end of stream"));
        }
        Ok(())
    }
}
