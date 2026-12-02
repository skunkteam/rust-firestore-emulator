use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use emulator_http::{GrpcRpcSnapshot, RpcOutcomeCounts};
use http::{Request, Response};
use http_body::{Body, Frame, SizeHint};
use tower::Service;

const GRPC_STATUS_HEADER: &str = "grpc-status";

/// Classification of Firestore v1 gRPC service paths plus an `Other` bucket for unrecognized RPCs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum GrpcMethod {
    GetDocument,
    BatchGetDocuments,
    Commit,
    CreateDocument,
    ListDocuments,
    UpdateDocument,
    DeleteDocument,
    BeginTransaction,
    Rollback,
    RunQuery,
    ExecutePipeline,
    RunAggregationQuery,
    PartitionQuery,
    Write,
    Listen,
    ListCollectionIds,
    BatchWrite,
    Other,
}

impl GrpcMethod {
    const COUNT: usize = 18;

    /// Classifies a gRPC HTTP/2 request `:path` into one of the 17 Firestore RPC methods or
    /// `Other`.
    pub(crate) fn from_path(path: &str) -> Self {
        match path {
            "/google.firestore.v1.Firestore/GetDocument" => Self::GetDocument,
            "/google.firestore.v1.Firestore/BatchGetDocuments" => Self::BatchGetDocuments,
            "/google.firestore.v1.Firestore/Commit" => Self::Commit,
            "/google.firestore.v1.Firestore/CreateDocument" => Self::CreateDocument,
            "/google.firestore.v1.Firestore/ListDocuments" => Self::ListDocuments,
            "/google.firestore.v1.Firestore/UpdateDocument" => Self::UpdateDocument,
            "/google.firestore.v1.Firestore/DeleteDocument" => Self::DeleteDocument,
            "/google.firestore.v1.Firestore/BeginTransaction" => Self::BeginTransaction,
            "/google.firestore.v1.Firestore/Rollback" => Self::Rollback,
            "/google.firestore.v1.Firestore/RunQuery" => Self::RunQuery,
            "/google.firestore.v1.Firestore/ExecutePipeline" => Self::ExecutePipeline,
            "/google.firestore.v1.Firestore/RunAggregationQuery" => Self::RunAggregationQuery,
            "/google.firestore.v1.Firestore/PartitionQuery" => Self::PartitionQuery,
            "/google.firestore.v1.Firestore/Write" => Self::Write,
            "/google.firestore.v1.Firestore/Listen" => Self::Listen,
            "/google.firestore.v1.Firestore/ListCollectionIds" => Self::ListCollectionIds,
            "/google.firestore.v1.Firestore/BatchWrite" => Self::BatchWrite,
            _ => Self::Other,
        }
    }

    const fn index(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Default)]
struct MethodCounters {
    started: AtomicU64,
    ok: AtomicU64,
    error: AtomicU64,
    cancelled: AtomicU64,
}

impl MethodCounters {
    fn snapshot(&self) -> RpcOutcomeCounts {
        // Load completion totals with Acquire BEFORE loading `started` with Relaxed so any
        // observed completion (stored with Release) guarantees the prior `started` increment is
        // visible in the snapshot.
        let ok = self.ok.load(Ordering::Acquire);
        let error = self.error.load(Ordering::Acquire);
        let cancelled = self.cancelled.load(Ordering::Acquire);
        let started = self.started.load(Ordering::Relaxed);
        let completed = ok.saturating_add(error).saturating_add(cancelled);
        let in_flight = started.saturating_sub(completed);
        RpcOutcomeCounts {
            ok,
            error,
            cancelled,
            in_flight,
        }
    }
}

/// Lock-free cumulative per-method gRPC RPC counters using 2 atomic RMWs per call (`started` at
/// entry, outcome at completion).
#[derive(Debug, Default)]
pub(crate) struct GrpcRpcCounters {
    buckets: [MethodCounters; GrpcMethod::COUNT],
}

impl GrpcRpcCounters {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn begin(self: &Arc<Self>, method: GrpcMethod) -> GrpcInFlightGuard {
        self.buckets[method.index()]
            .started
            .fetch_add(1, Ordering::Relaxed);
        GrpcInFlightGuard {
            counters: Some(Arc::clone(self)),
            method,
        }
    }

    fn record_ok(&self, method: GrpcMethod) {
        self.buckets[method.index()]
            .ok
            .fetch_add(1, Ordering::Release);
    }

    fn record_error(&self, method: GrpcMethod) {
        self.buckets[method.index()]
            .error
            .fetch_add(1, Ordering::Release);
    }

    fn record_cancelled(&self, method: GrpcMethod) {
        self.buckets[method.index()]
            .cancelled
            .fetch_add(1, Ordering::Release);
    }

    pub(crate) fn snapshot(&self) -> GrpcRpcSnapshot {
        GrpcRpcSnapshot {
            get_document: self.buckets[GrpcMethod::GetDocument.index()].snapshot(),
            batch_get_documents: self.buckets[GrpcMethod::BatchGetDocuments.index()].snapshot(),
            commit: self.buckets[GrpcMethod::Commit.index()].snapshot(),
            create_document: self.buckets[GrpcMethod::CreateDocument.index()].snapshot(),
            list_documents: self.buckets[GrpcMethod::ListDocuments.index()].snapshot(),
            update_document: self.buckets[GrpcMethod::UpdateDocument.index()].snapshot(),
            delete_document: self.buckets[GrpcMethod::DeleteDocument.index()].snapshot(),
            begin_transaction: self.buckets[GrpcMethod::BeginTransaction.index()].snapshot(),
            rollback: self.buckets[GrpcMethod::Rollback.index()].snapshot(),
            run_query: self.buckets[GrpcMethod::RunQuery.index()].snapshot(),
            execute_pipeline: self.buckets[GrpcMethod::ExecutePipeline.index()].snapshot(),
            run_aggregation_query: self.buckets[GrpcMethod::RunAggregationQuery.index()].snapshot(),
            partition_query: self.buckets[GrpcMethod::PartitionQuery.index()].snapshot(),
            write: self.buckets[GrpcMethod::Write.index()].snapshot(),
            listen: self.buckets[GrpcMethod::Listen.index()].snapshot(),
            list_collection_ids: self.buckets[GrpcMethod::ListCollectionIds.index()].snapshot(),
            batch_write: self.buckets[GrpcMethod::BatchWrite.index()].snapshot(),
            other: self.buckets[GrpcMethod::Other.index()].snapshot(),
        }
    }
}

/// Armed RAII guard recording a gRPC RPC's terminal outcome (`ok`, `error`, or `cancelled` on
/// premature drop).
#[derive(Debug)]
pub(crate) struct GrpcInFlightGuard {
    counters: Option<Arc<GrpcRpcCounters>>,
    method:   GrpcMethod,
}

impl GrpcInFlightGuard {
    pub(crate) fn finish_ok(mut self) {
        if let Some(counters) = self.counters.take() {
            counters.record_ok(self.method);
        }
    }

    pub(crate) fn finish_error(mut self) {
        if let Some(counters) = self.counters.take() {
            counters.record_error(self.method);
        }
    }
}

impl Drop for GrpcInFlightGuard {
    fn drop(&mut self) {
        if let Some(counters) = self.counters.take() {
            counters.record_cancelled(self.method);
        }
    }
}

/// Tower service wrapper classifying gRPC requests and tracking their lifecycle through headers
/// and streaming response frames without per-request heap allocations on `Unpin` inner futures and
/// bodies.
#[derive(Clone, Debug)]
pub(crate) struct GrpcMetricsService<S> {
    inner:    S,
    counters: Arc<GrpcRpcCounters>,
}

impl<S> GrpcMetricsService<S> {
    pub(crate) fn new(inner: S, counters: Arc<GrpcRpcCounters>) -> Self {
        Self { inner, counters }
    }
}

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for GrpcMetricsService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>>,
    S::Future: Unpin,
    ResBody: Body + Unpin,
{
    type Response = Response<GrpcMetricsBody<ResBody>>;
    type Error = S::Error;
    type Future = GrpcMetricsFuture<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        let method = GrpcMethod::from_path(req.uri().path());
        let guard = self.counters.begin(method);
        GrpcMetricsFuture {
            inner: self.inner.call(req),
            guard: Some(guard),
        }
    }
}

/// Response future wrapper that finalizes `GrpcInFlightGuard` on future errors, HTTP errors,
/// trailers-only responses, or already-ended 2xx bodies, or passes the guard into
/// [`GrpcMetricsBody::grpc`] for active streams.
#[derive(Debug)]
pub(crate) struct GrpcMetricsFuture<F> {
    inner: F,
    guard: Option<GrpcInFlightGuard>,
}

impl<F, ResBody, E> Future for GrpcMetricsFuture<F>
where
    F: Future<Output = Result<Response<ResBody>, E>> + Unpin,
    ResBody: Body + Unpin,
{
    type Output = Result<Response<GrpcMetricsBody<ResBody>>, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(err)) => {
                if let Some(guard) = this.guard.take() {
                    guard.finish_error();
                }
                Poll::Ready(Err(err))
            }
            Poll::Ready(Ok(resp)) => {
                let guard = this.guard.take();
                let (parts, body) = resp.into_parts();
                let wrapped = if !parts.status.is_success() {
                    if let Some(guard) = guard {
                        guard.finish_error();
                    }
                    GrpcMetricsBody::passthrough(body)
                } else if let Some(grpc_status) = parts.headers.get(GRPC_STATUS_HEADER) {
                    if let Some(guard) = guard {
                        match grpc_status.to_str() {
                            Ok("0") => guard.finish_ok(),
                            Ok(_) | Err(_) => guard.finish_error(),
                        }
                    }
                    GrpcMetricsBody::passthrough(body)
                } else if body.is_end_stream() {
                    if let Some(guard) = guard {
                        guard.finish_ok();
                    }
                    GrpcMetricsBody::passthrough(body)
                } else if let Some(guard) = guard {
                    GrpcMetricsBody::grpc(body, guard)
                } else {
                    GrpcMetricsBody::passthrough(body)
                };
                Poll::Ready(Ok(Response::from_parts(parts, wrapped)))
            }
        }
    }
}

/// Zero-reboxing response body wrapper used by both the metered gRPC service and the unmetered
/// HTTP pass-through branch in `MultiplexLayer`.
#[derive(Debug)]
pub(crate) struct GrpcMetricsBody<B> {
    inner: B,
    guard: Option<GrpcInFlightGuard>,
}

impl<B> GrpcMetricsBody<B> {
    pub(crate) fn grpc(inner: B, guard: GrpcInFlightGuard) -> Self {
        Self {
            inner,
            guard: Some(guard),
        }
    }

    pub(crate) fn passthrough(inner: B) -> Self {
        Self { inner, guard: None }
    }
}

impl<B: Body + Unpin> Body for GrpcMetricsBody<B> {
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let res = Pin::new(&mut this.inner).poll_frame(cx);
        if this.guard.is_some() {
            match &res {
                Poll::Pending => {}
                Poll::Ready(Some(Ok(frame))) => {
                    if let Some(headers) = frame.trailers_ref() {
                        if let Some(guard) = this.guard.take() {
                            match headers.get(GRPC_STATUS_HEADER).map(|v| v.to_str()) {
                                Some(Ok("0")) => guard.finish_ok(),
                                // Trailers without `grpc-status` (after headers also omitted it)
                                // violate gRPC-over-HTTP/2 framing and count as `error`.
                                None | Some(Ok(_)) | Some(Err(_)) => guard.finish_error(),
                            }
                        }
                    } else if this.inner.is_end_stream()
                        && let Some(guard) = this.guard.take()
                    {
                        guard.finish_ok();
                    }
                }
                Poll::Ready(None) => {
                    if let Some(guard) = this.guard.take() {
                        guard.finish_ok();
                    }
                }
                Poll::Ready(Some(Err(_))) => {
                    if let Some(guard) = this.guard.take() {
                        guard.finish_error();
                    }
                }
            }
        }
        res
    }

    fn is_end_stream(&self) -> bool {
        self.guard.is_none() && self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::VecDeque,
        convert::Infallible,
        future::{Future, pending, ready},
        pin::Pin,
        sync::Arc,
        task::{Context, Poll},
    };

    use bytes::Bytes;
    use emulator_http::RpcOutcomeCounts;
    use http::{HeaderMap, HeaderValue, Request, Response, StatusCode};
    use http_body::{Body, Frame, SizeHint};
    use http_body_util::{BodyExt, Empty, Full};
    use tower::{Service, ServiceExt};

    use super::{
        GrpcInFlightGuard, GrpcMethod, GrpcMetricsBody, GrpcMetricsService, GrpcRpcCounters,
    };

    const _: fn() = || {
        fn assert_guard_bounds<T: Send + Sync + Unpin + 'static>() {}
        assert_guard_bounds::<GrpcInFlightGuard>();
    };

    #[derive(Clone)]
    struct StubService<F> {
        call_fn: Arc<dyn Fn(Request<Empty<Bytes>>) -> F + Send + Sync>,
    }

    impl<F> StubService<F> {
        fn new(call_fn: impl Fn(Request<Empty<Bytes>>) -> F + Send + Sync + 'static) -> Self {
            Self {
                call_fn: Arc::new(call_fn),
            }
        }
    }

    impl<F, ResBody, E> Service<Request<Empty<Bytes>>> for StubService<F>
    where
        F: Future<Output = Result<Response<ResBody>, E>>,
    {
        type Response = Response<ResBody>;
        type Error = E;
        type Future = F;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, req: Request<Empty<Bytes>>) -> Self::Future {
            (self.call_fn)(req)
        }
    }

    enum ScriptedStep {
        Pending,
        Data {
            bytes: &'static [u8],
            end_stream_now: bool,
        },
        Trailers(HeaderMap),
        Error(&'static str),
        Eof,
    }

    struct ScriptedBody {
        steps:      VecDeque<ScriptedStep>,
        end_stream: bool,
    }

    impl ScriptedBody {
        fn new(steps: impl IntoIterator<Item = ScriptedStep>) -> Self {
            Self {
                steps:      steps.into_iter().collect(),
                end_stream: false,
            }
        }
    }

    impl Body for ScriptedBody {
        type Data = Bytes;
        type Error = &'static str;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            match self.steps.pop_front() {
                None | Some(ScriptedStep::Eof) => {
                    self.end_stream = true;
                    Poll::Ready(None)
                }
                Some(ScriptedStep::Pending) => Poll::Pending,
                Some(ScriptedStep::Data {
                    bytes,
                    end_stream_now,
                }) => {
                    if end_stream_now {
                        self.end_stream = true;
                    }
                    Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(bytes)))))
                }
                Some(ScriptedStep::Trailers(headers)) => {
                    self.end_stream = true;
                    Poll::Ready(Some(Ok(Frame::trailers(headers))))
                }
                Some(ScriptedStep::Error(err)) => {
                    self.end_stream = true;
                    Poll::Ready(Some(Err(err)))
                }
            }
        }

        fn is_end_stream(&self) -> bool {
            self.end_stream
        }

        fn size_hint(&self) -> SizeHint {
            SizeHint::default()
        }
    }

    fn grpc_request(path: &str) -> Request<Empty<Bytes>> {
        Request::builder().uri(path).body(Empty::new()).unwrap()
    }

    fn trailers_with_status(val: HeaderValue) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("grpc-status", val);
        headers
    }

    #[test]
    fn from_path_maps_all_17_firestore_methods_and_other() {
        let cases = [
            (
                "/google.firestore.v1.Firestore/GetDocument",
                GrpcMethod::GetDocument,
            ),
            (
                "/google.firestore.v1.Firestore/BatchGetDocuments",
                GrpcMethod::BatchGetDocuments,
            ),
            ("/google.firestore.v1.Firestore/Commit", GrpcMethod::Commit),
            (
                "/google.firestore.v1.Firestore/CreateDocument",
                GrpcMethod::CreateDocument,
            ),
            (
                "/google.firestore.v1.Firestore/ListDocuments",
                GrpcMethod::ListDocuments,
            ),
            (
                "/google.firestore.v1.Firestore/UpdateDocument",
                GrpcMethod::UpdateDocument,
            ),
            (
                "/google.firestore.v1.Firestore/DeleteDocument",
                GrpcMethod::DeleteDocument,
            ),
            (
                "/google.firestore.v1.Firestore/BeginTransaction",
                GrpcMethod::BeginTransaction,
            ),
            (
                "/google.firestore.v1.Firestore/Rollback",
                GrpcMethod::Rollback,
            ),
            (
                "/google.firestore.v1.Firestore/RunQuery",
                GrpcMethod::RunQuery,
            ),
            (
                "/google.firestore.v1.Firestore/ExecutePipeline",
                GrpcMethod::ExecutePipeline,
            ),
            (
                "/google.firestore.v1.Firestore/RunAggregationQuery",
                GrpcMethod::RunAggregationQuery,
            ),
            (
                "/google.firestore.v1.Firestore/PartitionQuery",
                GrpcMethod::PartitionQuery,
            ),
            ("/google.firestore.v1.Firestore/Write", GrpcMethod::Write),
            ("/google.firestore.v1.Firestore/Listen", GrpcMethod::Listen),
            (
                "/google.firestore.v1.Firestore/ListCollectionIds",
                GrpcMethod::ListCollectionIds,
            ),
            (
                "/google.firestore.v1.Firestore/BatchWrite",
                GrpcMethod::BatchWrite,
            ),
        ];

        assert_eq!(cases.len(), 17);
        for (idx, (path, expected)) in cases.iter().enumerate() {
            assert_eq!(GrpcMethod::from_path(path), *expected);
            assert_eq!(expected.index(), idx);
        }

        for unknown in [
            "",
            "/",
            "/google.firestore.v1.Firestore/GetDocument/",
            "/google.firestore.v1.firestore/GetDocument",
            "/google.firestore.admin.v1.FirestoreAdmin/GetDatabase",
            "/emulator/v1/usage-summary",
        ] {
            assert_eq!(GrpcMethod::from_path(unknown), GrpcMethod::Other);
        }
        assert_eq!(GrpcMethod::Other.index(), 17);
    }

    #[test]
    fn counters_track_in_flight_via_2rmw_and_accumulate_across_threads() {
        let counters = Arc::new(GrpcRpcCounters::new());
        assert_eq!(
            counters.snapshot().get_document,
            RpcOutcomeCounts::default()
        );

        let g_ok = counters.begin(GrpcMethod::GetDocument);
        let g_err = counters.begin(GrpcMethod::GetDocument);
        let g_cancel = counters.begin(GrpcMethod::GetDocument);
        assert_eq!(
            counters.snapshot().get_document,
            RpcOutcomeCounts {
                ok: 0,
                error: 0,
                cancelled: 0,
                in_flight: 3,
            }
        );

        g_ok.finish_ok();
        assert_eq!(
            counters.snapshot().get_document,
            RpcOutcomeCounts {
                ok: 1,
                error: 0,
                cancelled: 0,
                in_flight: 2,
            }
        );

        g_err.finish_error();
        assert_eq!(
            counters.snapshot().get_document,
            RpcOutcomeCounts {
                ok: 1,
                error: 1,
                cancelled: 0,
                in_flight: 1,
            }
        );

        drop(g_cancel);
        assert_eq!(
            counters.snapshot().get_document,
            RpcOutcomeCounts {
                ok: 1,
                error: 1,
                cancelled: 1,
                in_flight: 0,
            }
        );

        const THREADS: usize = 4;
        const ITERS: usize = 500;
        let handles: Vec<_> = (0..THREADS)
            .map(|tid| {
                let counters = Arc::clone(&counters);
                std::thread::spawn(move || {
                    for iter in 0..ITERS {
                        let guard = counters.begin(GrpcMethod::Commit);
                        match (tid + iter) % 3 {
                            0 => guard.finish_ok(),
                            1 => guard.finish_error(),
                            _ => drop(guard),
                        }
                        if iter % 50 == 0 {
                            let snap = counters.snapshot().commit;
                            assert!(snap.in_flight <= THREADS as u64);
                        }
                    }
                })
            })
            .collect();

        for handle in handles {
            handle.join().unwrap();
        }

        let commit = counters.snapshot().commit;
        assert_eq!(commit.in_flight, 0);
        assert_eq!(
            commit.ok + commit.error + commit.cancelled,
            (THREADS * ITERS) as u64
        );
        assert!(commit.ok > 0 && commit.error > 0 && commit.cancelled > 0);
    }

    #[tokio::test]
    async fn future_records_service_error_and_pending_drop_cancellation() {
        let counters = Arc::new(GrpcRpcCounters::new());

        let err_svc = GrpcMetricsService::new(
            StubService::new(|_req| ready(Err::<Response<Empty<Bytes>>, &'static str>("boom"))),
            Arc::clone(&counters),
        );
        let res = err_svc
            .oneshot(grpc_request("/google.firestore.v1.Firestore/Commit"))
            .await;
        assert_eq!(res.unwrap_err(), "boom");
        assert_eq!(
            counters.snapshot().commit,
            RpcOutcomeCounts {
                ok: 0,
                error: 1,
                cancelled: 0,
                in_flight: 0,
            }
        );

        let mut pending_svc = GrpcMetricsService::new(
            StubService::new(|_req| {
                Box::pin(pending::<Result<Response<Empty<Bytes>>, Infallible>>())
            }),
            Arc::clone(&counters),
        );
        let mut fut = pending_svc
            .ready()
            .await
            .unwrap()
            .call(grpc_request("/google.firestore.v1.Firestore/Listen"));
        assert!(futures_util::poll!(&mut fut).is_pending());
        assert_eq!(
            counters.snapshot().listen,
            RpcOutcomeCounts {
                ok: 0,
                error: 0,
                cancelled: 0,
                in_flight: 1,
            }
        );

        drop(fut);
        assert_eq!(
            counters.snapshot().listen,
            RpcOutcomeCounts {
                ok: 0,
                error: 0,
                cancelled: 1,
                in_flight: 0,
            }
        );
    }

    #[tokio::test]
    async fn future_enforces_status_trailers_only_and_empty_2xx_precedence() {
        let counters = Arc::new(GrpcRpcCounters::new());

        // 1. Non-2xx HTTP status takes precedence over grpc-status: "0" and empty end-of-stream.
        let non_2xx_svc = GrpcMetricsService::new(
            StubService::new(|_req| {
                let resp = Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .header("grpc-status", "0")
                    .body(Empty::<Bytes>::new())
                    .unwrap();
                ready(Ok::<_, Infallible>(resp))
            }),
            Arc::clone(&counters),
        );
        let non_2xx_resp = non_2xx_svc
            .oneshot(grpc_request("/google.firestore.v1.Firestore/GetDocument"))
            .await
            .unwrap();
        assert!(non_2xx_resp.body().is_end_stream());
        assert_eq!(
            counters.snapshot().get_document,
            RpcOutcomeCounts {
                ok: 0,
                error: 1,
                cancelled: 0,
                in_flight: 0,
            }
        );

        // 2. Trailers-only 200 OK with grpc-status: "0" -> ok, passthrough.
        let trailers_ok_svc = GrpcMetricsService::new(
            StubService::new(|_req| {
                let resp = Response::builder()
                    .status(StatusCode::OK)
                    .header("grpc-status", "0")
                    .body(ScriptedBody::new([ScriptedStep::Pending]))
                    .unwrap();
                ready(Ok::<_, Infallible>(resp))
            }),
            Arc::clone(&counters),
        );
        let trailers_ok_resp = trailers_ok_svc
            .oneshot(grpc_request("/google.firestore.v1.Firestore/Rollback"))
            .await
            .unwrap();
        drop(trailers_ok_resp);
        assert_eq!(
            counters.snapshot().rollback,
            RpcOutcomeCounts {
                ok: 1,
                error: 0,
                cancelled: 0,
                in_flight: 0,
            }
        );

        // 3. Trailers-only 200 OK with non-zero grpc-status (e.g. 13) -> error even when
        //    is_end_stream() is already true!
        let trailers_err_svc = GrpcMetricsService::new(
            StubService::new(|_req| {
                let resp = Response::builder()
                    .status(StatusCode::OK)
                    .header("grpc-status", "13")
                    .body(Empty::<Bytes>::new())
                    .unwrap();
                ready(Ok::<_, Infallible>(resp))
            }),
            Arc::clone(&counters),
        );
        let trailers_err_resp = trailers_err_svc
            .oneshot(grpc_request(
                "/google.firestore.v1.Firestore/DeleteDocument",
            ))
            .await
            .unwrap();
        assert!(trailers_err_resp.body().is_end_stream());
        assert_eq!(
            counters.snapshot().delete_document,
            RpcOutcomeCounts {
                ok: 0,
                error: 1,
                cancelled: 0,
                in_flight: 0,
            }
        );

        // 4. Trailers-only 200 OK with non-UTF-8 grpc-status -> error.
        let non_utf8_svc = GrpcMetricsService::new(
            StubService::new(|_req| {
                let resp = Response::builder()
                    .status(StatusCode::OK)
                    .header("grpc-status", HeaderValue::from_bytes(&[0xFF]).unwrap())
                    .body(Empty::<Bytes>::new())
                    .unwrap();
                ready(Ok::<_, Infallible>(resp))
            }),
            Arc::clone(&counters),
        );
        let _resp = non_utf8_svc
            .oneshot(grpc_request(
                "/google.firestore.v1.Firestore/UpdateDocument",
            ))
            .await
            .unwrap();
        assert_eq!(
            counters.snapshot().update_document,
            RpcOutcomeCounts {
                ok: 0,
                error: 1,
                cancelled: 0,
                in_flight: 0,
            }
        );

        // 5. Empty 2xx body with is_end_stream() == true -> ok immediately.
        let empty_ok_svc = GrpcMetricsService::new(
            StubService::new(|_req| {
                ready(Ok::<_, Infallible>(Response::new(Empty::<Bytes>::new())))
            }),
            Arc::clone(&counters),
        );
        let empty_ok_resp = empty_ok_svc
            .oneshot(grpc_request("/google.firestore.v1.Firestore/BatchWrite"))
            .await
            .unwrap();
        assert!(empty_ok_resp.body().is_end_stream());
        assert_eq!(
            counters.snapshot().batch_write,
            RpcOutcomeCounts {
                ok: 1,
                error: 0,
                cancelled: 0,
                in_flight: 0,
            }
        );
    }

    #[tokio::test]
    async fn body_tracks_data_end_stream_trailers_eof_errors_and_premature_drop() {
        let counters = Arc::new(GrpcRpcCounters::new());

        // 1. Final Frame::data where inner.is_end_stream() becomes true -> ok immediately without
        //    needing a follow-up Poll::Ready(None) poll!
        let mut full_svc = GrpcMetricsService::new(
            StubService::new(|_req| {
                ready(Ok::<_, Infallible>(Response::new(Full::new(
                    Bytes::from_static(b"payload"),
                ))))
            }),
            Arc::clone(&counters),
        );
        let resp = full_svc
            .ready()
            .await
            .unwrap()
            .call(grpc_request(
                "/google.firestore.v1.Firestore/CreateDocument",
            ))
            .await
            .unwrap();
        let mut body = resp.into_body();
        assert!(!body.is_end_stream());
        assert_eq!(body.size_hint().exact(), Some(7));
        assert_eq!(counters.snapshot().create_document.in_flight, 1);

        let frame = body.frame().await.unwrap().unwrap();
        assert_eq!(frame.into_data().unwrap(), Bytes::from_static(b"payload"));
        assert!(body.is_end_stream());
        assert_eq!(
            counters.snapshot().create_document,
            RpcOutcomeCounts {
                ok: 1,
                error: 0,
                cancelled: 0,
                in_flight: 0,
            }
        );
        drop(body);
        assert_eq!(counters.snapshot().create_document.cancelled, 0);

        // 2. Streaming data + trailer grpc-status: "0" -> ok.
        let mut ok_stream = GrpcMetricsBody::grpc(
            ScriptedBody::new([
                ScriptedStep::Data {
                    bytes: b"chunk",
                    end_stream_now: false,
                },
                ScriptedStep::Trailers(trailers_with_status(HeaderValue::from_static("0"))),
            ]),
            counters.begin(GrpcMethod::RunQuery),
        );
        assert!(!ok_stream.is_end_stream());
        assert!(ok_stream.frame().await.unwrap().unwrap().is_data());
        assert!(!ok_stream.is_end_stream());
        assert_eq!(counters.snapshot().run_query.in_flight, 1);
        assert!(ok_stream.frame().await.unwrap().unwrap().is_trailers());
        assert!(ok_stream.is_end_stream());
        assert_eq!(
            counters.snapshot().run_query,
            RpcOutcomeCounts {
                ok: 1,
                error: 0,
                cancelled: 0,
                in_flight: 0,
            }
        );

        // 3. Server trailer grpc-status: "1" (CANCELLED) -> error (not cancelled).
        let mut server_cancelled_trailer = GrpcMetricsBody::grpc(
            ScriptedBody::new([ScriptedStep::Trailers(trailers_with_status(
                HeaderValue::from_static("1"),
            ))]),
            counters.begin(GrpcMethod::BatchGetDocuments),
        );
        assert!(
            server_cancelled_trailer
                .frame()
                .await
                .unwrap()
                .unwrap()
                .is_trailers()
        );
        assert_eq!(
            counters.snapshot().batch_get_documents,
            RpcOutcomeCounts {
                ok: 0,
                error: 1,
                cancelled: 0,
                in_flight: 0,
            }
        );

        // 4. Trailer without grpc-status -> error; non-UTF-8 trailer grpc-status -> error.
        let mut absent_trailer = GrpcMetricsBody::grpc(
            ScriptedBody::new([ScriptedStep::Trailers(HeaderMap::new())]),
            counters.begin(GrpcMethod::ListDocuments),
        );
        assert!(absent_trailer.frame().await.unwrap().unwrap().is_trailers());
        assert_eq!(counters.snapshot().list_documents.error, 1);

        let mut bad_trailer = GrpcMetricsBody::grpc(
            ScriptedBody::new([ScriptedStep::Trailers(trailers_with_status(
                HeaderValue::from_bytes(&[0xFF]).unwrap(),
            ))]),
            counters.begin(GrpcMethod::ListCollectionIds),
        );
        assert!(bad_trailer.frame().await.unwrap().unwrap().is_trailers());
        assert_eq!(counters.snapshot().list_collection_ids.error, 1);

        // 5. Stream error -> error.
        let mut stream_err = GrpcMetricsBody::grpc(
            ScriptedBody::new([ScriptedStep::Error("rst")]),
            counters.begin(GrpcMethod::ExecutePipeline),
        );
        assert_eq!(stream_err.frame().await.unwrap().unwrap_err(), "rst");
        assert_eq!(
            counters.snapshot().execute_pipeline,
            RpcOutcomeCounts {
                ok: 0,
                error: 1,
                cancelled: 0,
                in_flight: 0,
            }
        );

        // 6. Stream EOF without trailers -> ok.
        let mut eof_stream = GrpcMetricsBody::grpc(
            ScriptedBody::new([
                ScriptedStep::Data {
                    bytes: b"part",
                    end_stream_now: false,
                },
                ScriptedStep::Eof,
            ]),
            counters.begin(GrpcMethod::RunAggregationQuery),
        );
        assert!(eof_stream.frame().await.unwrap().unwrap().is_data());
        assert!(eof_stream.frame().await.is_none());
        assert_eq!(
            counters.snapshot().run_aggregation_query,
            RpcOutcomeCounts {
                ok: 1,
                error: 0,
                cancelled: 0,
                in_flight: 0,
            }
        );

        // 7. Premature drop while stream is pending mid-stream -> cancelled.
        let mut dropped_stream = GrpcMetricsBody::grpc(
            ScriptedBody::new([
                ScriptedStep::Data {
                    bytes: b"part",
                    end_stream_now: false,
                },
                ScriptedStep::Pending,
            ]),
            counters.begin(GrpcMethod::Write),
        );
        assert!(dropped_stream.frame().await.unwrap().unwrap().is_data());
        {
            let mut next_fut = std::pin::pin!(dropped_stream.frame());
            assert!(futures_util::poll!(&mut next_fut).is_pending());
        }
        assert_eq!(counters.snapshot().write.in_flight, 1);
        drop(dropped_stream);
        assert_eq!(
            counters.snapshot().write,
            RpcOutcomeCounts {
                ok: 0,
                error: 0,
                cancelled: 1,
                in_flight: 0,
            }
        );

        // 8. Passthrough body passes frames through untouched and mirrors inner.is_end_stream().
        let mut passthrough = GrpcMetricsBody::passthrough(ScriptedBody::new([
            ScriptedStep::Data {
                bytes: b"http",
                end_stream_now: false,
            },
            ScriptedStep::Eof,
        ]));
        assert!(!passthrough.is_end_stream());
        assert!(passthrough.frame().await.unwrap().unwrap().is_data());
        assert!(passthrough.frame().await.is_none());
        assert!(passthrough.is_end_stream());
        assert_eq!(counters.snapshot().other, RpcOutcomeCounts::default());
    }

    #[test]
    fn from_path_covers_all_firestore_proto_rpcs() {
        let proto =
            include_str!("../crates/googleapis/include/google/firestore/v1/firestore.proto");
        let mut brace_depth = 0usize;
        let mut proto_rpcs = Vec::new();
        for line in proto.lines() {
            let trimmed = line.trim();
            if brace_depth == 0 {
                if trimmed.starts_with("service Firestore {") {
                    brace_depth = 1;
                }
                continue;
            }
            if brace_depth == 1
                && let Some(rest) = trimmed.strip_prefix("rpc ")
                && let Some(name) = rest.split(['(', ' ']).next()
                && !name.is_empty()
            {
                proto_rpcs.push(name);
            }
            brace_depth = brace_depth
                .saturating_add(line.matches('{').count())
                .saturating_sub(line.matches('}').count());
            if brace_depth == 0 {
                break;
            }
        }
        assert_eq!(proto_rpcs.len(), 17);
        for rpc_name in proto_rpcs {
            let path = format!("/google.firestore.v1.Firestore/{rpc_name}");
            assert_ne!(
                GrpcMethod::from_path(&path),
                GrpcMethod::Other,
                "unmapped Firestore RPC in firestore.proto: {path}"
            );
        }
    }
}
