use std::{
    collections::{BTreeMap, HashMap},
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use emulator_database::{DatabaseUsageSummary, FirestoreProject};
use emulator_http::{GrpcRpcSnapshot, RpcOutcomeCounts};
use emulator_tracing::DefaultTracing;
use googleapis::{
    fields,
    google::firestore::v1::{
        BatchGetDocumentsRequest, BatchWriteRequest, BeginTransactionRequest, CommitRequest,
        CreateDocumentRequest, DeleteDocumentRequest, Document, ExecutePipelineRequest,
        GetDocumentRequest, ListCollectionIdsRequest, ListDocumentsRequest, ListenRequest,
        ListenResponse, PartitionQueryRequest, RollbackRequest, RunAggregationQueryRequest,
        RunQueryRequest, StructuredAggregationQuery, StructuredQuery, Target, TransactionOptions,
        UpdateDocumentRequest, Value, Write,
        execute_pipeline_request::PipelineType,
        firestore_client::FirestoreClient,
        get_document_request, listen_request,
        listen_response::ResponseType,
        run_aggregation_query_request, run_query_request,
        structured_aggregation_query::{Aggregation, aggregation},
        structured_query::CollectionSelector,
        target::{self, DocumentsTarget},
        target_change::TargetChangeType,
        write,
    },
};
use googletest::prelude::*;
use http::{HeaderMap, Method, StatusCode, header};
use http_body_util::{BodyExt, Empty, Full};
use hyper_util::rt::TokioIo;
use serde_json::{Value as JsonValue, json};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, transport::Channel};
use tower::{Service, ServiceExt};

use crate::harness::{
    builders::{
        PipelineSpec, doc_mask, doc_path, split_doc_parent_collection_id,
        split_parent_and_collection,
    },
    env::{DATABASE_ROOT, DOCUMENTS_ROOT, TestEnv},
    matchers::assert_status_code,
    stream::{collect_aggregation, collect_batch_get, collect_pipeline, collect_run_query},
};

struct MultiplexServer {
    project: &'static FirestoreProject,
    addr: SocketAddr,
    channel: Channel,
    shutdown_tx: oneshot::Sender<()>,
    server_task: JoinHandle<firestore_emulator::Result<()>>,
}

impl MultiplexServer {
    async fn start(env: TestEnv) -> Self {
        let project: &'static FirestoreProject = env.build_project();
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind ephemeral loopback TCP port");
        let addr = listener.local_addr().expect("listener local_addr");
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            firestore_emulator::run(
                project,
                listener,
                async move {
                    let _unused = shutdown_rx.await;
                },
                DefaultTracing::start(),
            )
            .await
        });

        let channel = connect_channel(addr).await;
        Self {
            project,
            addr,
            channel,
            shutdown_tx,
            server_task,
        }
    }

    fn grpc(&self) -> FirestoreClient<Channel> {
        FirestoreClient::new(self.channel.clone())
    }

    async fn http1_raw(
        &self,
        method: Method,
        path_and_query: &str,
        content_type: Option<&str>,
        payload: Bytes,
    ) -> (StatusCode, HeaderMap, Bytes) {
        send_http1_raw(self.addr, method, path_and_query, content_type, payload).await
    }

    async fn http1_json(
        &self,
        method: Method,
        path_and_query: &str,
        body: Option<&JsonValue>,
    ) -> (StatusCode, HeaderMap, JsonValue) {
        let (ct, payload) = match body {
            Some(v) => (
                Some("application/json"),
                Bytes::from(serde_json::to_vec(v).expect("serialize JSON request")),
            ),
            None => (None, Bytes::new()),
        };
        let (status, headers, bytes) = self.http1_raw(method, path_and_query, ct, payload).await;
        let parsed = if bytes.is_empty() {
            JsonValue::Null
        } else {
            serde_json::from_slice(&bytes).expect("parse HTTP JSON response")
        };
        (status, headers, parsed)
    }

    async fn fetch_usage_summary(&self, query: &str) -> (HeaderMap, String, JsonValue) {
        let uri = if query.is_empty() {
            "/emulator/v1/usage-summary".to_string()
        } else {
            format!("/emulator/v1/usage-summary?{query}")
        };
        let (status, headers, bytes) = self.http1_raw(Method::GET, &uri, None, Bytes::new()).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "GET {uri} failed with {status}: {}",
            String::from_utf8_lossy(&bytes)
        );
        assert_eq!(headers[header::CONTENT_TYPE], "application/json");
        assert_eq!(headers[header::CACHE_CONTROL], "no-cache");
        let disp = headers[header::CONTENT_DISPOSITION]
            .to_str()
            .expect("UTF-8 Content-Disposition");
        assert!(
            disp.starts_with("inline; filename=\"") && disp.ends_with(".json\""),
            "unexpected Content-Disposition: {disp}"
        );
        let raw_text = String::from_utf8(bytes.to_vec()).expect("UTF-8 JSON response");
        let json: JsonValue = serde_json::from_str(&raw_text).expect("valid usage summary JSON");
        (headers, raw_text, json)
    }

    async fn shutdown(self) {
        drop(self.channel);
        self.shutdown_tx
            .send(())
            .expect("send server shutdown signal");
        let run_result = tokio::time::timeout(Duration::from_secs(5), self.server_task)
            .await
            .expect("multiplexed server exited within 5s")
            .expect("server task did not panic");
        assert!(
            run_result.is_ok(),
            "firestore_emulator::run returned error: {run_result:?}"
        );
    }
}

async fn connect_channel(addr: SocketAddr) -> Channel {
    tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .expect("valid HTTP endpoint URI")
        .tcp_nodelay(true)
        .connect()
        .await
        .expect("connect HTTP/2 Tonic channel")
}

async fn send_http1_raw(
    addr: SocketAddr,
    method: Method,
    path_and_query: &str,
    content_type: Option<&str>,
    payload: Bytes,
) -> (StatusCode, HeaderMap, Bytes) {
    let stream = TcpStream::connect(addr)
        .await
        .expect("connect HTTP/1.1 TCP stream");
    stream.set_nodelay(true).expect("set TCP_NODELAY");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("HTTP/1.1 handshake");
    let conn_task = tokio::spawn(conn);

    let mut builder = http::Request::builder()
        .method(method)
        .uri(path_and_query)
        .header(header::HOST, addr.to_string())
        .header(header::CONNECTION, "close");
    if let Some(ct) = content_type {
        builder = builder.header(header::CONTENT_TYPE, ct);
    }
    let req = builder
        .body(Full::new(payload))
        .expect("build HTTP/1.1 request");
    let resp = sender
        .send_request(req)
        .await
        .expect("send HTTP/1.1 request");
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .expect("collect HTTP/1.1 response body")
        .to_bytes();
    drop(sender);
    conn_task
        .await
        .expect("HTTP/1.1 connection task did not panic")
        .expect("HTTP/1.1 connection completed cleanly");
    (status, headers, bytes)
}

fn decode_summary_parts(json: &JsonValue) -> (Vec<DatabaseUsageSummary>, GrpcRpcSnapshot) {
    let dbs: Vec<DatabaseUsageSummary> = serde_json::from_value(json["liveDatabases"].clone())
        .expect("decode liveDatabases as Vec<DatabaseUsageSummary>");
    let grpc: GrpcRpcSnapshot =
        serde_json::from_value(json["cumulativeSinceBoot"]["rpcs"]["grpc"].clone())
            .expect("decode cumulativeSinceBoot.rpcs.grpc as GrpcRpcSnapshot");
    (dbs, grpc)
}

fn upsert_write(full_doc_name: String, fields: HashMap<String, Value>) -> Write {
    Write {
        update_mask: None,
        update_transforms: vec![],
        current_document: None,
        operation: Some(write::Operation::Update(Document {
            name: full_doc_name,
            fields,
            create_time: None,
            update_time: None,
        })),
    }
}

async fn open_listen(
    client: &mut FirestoreClient<Channel>,
    rel_doc: &str,
) -> (
    mpsc::Sender<ListenRequest>,
    tonic::Streaming<ListenResponse>,
) {
    let (req_tx, req_rx) = mpsc::channel(4);
    let mut stream = client
        .listen(ReceiverStream::new(req_rx))
        .await
        .expect("open gRPC Listen stream")
        .into_inner();
    req_tx
        .send(ListenRequest {
            database: DATABASE_ROOT.to_string(),
            labels: HashMap::new(),
            target_change: Some(listen_request::TargetChange::AddTarget(Target {
                target_id: 1,
                once: false,
                expected_count: None,
                target_type: Some(target::TargetType::Documents(DocumentsTarget {
                    documents: vec![doc_path(rel_doc)],
                })),
                resume_type: None,
            })),
            request_options: None,
        })
        .await
        .expect("send AddTarget");

    loop {
        let msg = tokio::time::timeout(Duration::from_secs(2), stream.message())
            .await
            .expect("timed out waiting for Listen NoChange")
            .expect("Listen stream failed")
            .expect("Listen stream closed before NoChange");
        if let Some(ResponseType::TargetChange(tc)) = msg.response_type
            && tc.target_change_type == TargetChangeType::NoChange as i32
            && tc.target_ids.is_empty()
        {
            break;
        }
    }
    (req_tx, stream)
}

#[gtest]
#[tokio::test]
async fn e2e_grpc_unary_streaming_error_and_listen_lifecycle() {
    let server = MultiplexServer::start(TestEnv::enterprise()).await;
    let mut client = server.grpc();

    // 1. Empty server: HEAD and GET return 200 OK with inline JSON filename and zeroed counters;
    //    unknown ?database= fails 404 without lazy DB creation; DELETE returns 405.
    let (head_status, head_headers, head_body) = server
        .http1_raw(
            Method::HEAD,
            "/emulator/v1/usage-summary",
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(head_status, StatusCode::OK);
    assert!(head_body.is_empty());
    expect_eq!(head_headers[header::CONTENT_TYPE], "application/json");
    expect_eq!(head_headers[header::CACHE_CONTROL], "no-cache");
    let head_disp = head_headers[header::CONTENT_DISPOSITION].to_str().unwrap();
    assert!(
        head_disp.starts_with("inline; filename=\"firestore-emulator-usage-summary-")
            && head_disp.ends_with(".json\""),
        "unexpected HEAD disposition: {head_disp}"
    );

    let (missing_head, _, _) = server
        .http1_raw(
            Method::HEAD,
            "/emulator/v1/usage-summary?database=projects/test-project/databases/missing",
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(missing_head, StatusCode::NOT_FOUND);
    let (list_status, _, list_json) = server.http1_json(Method::GET, "/emulator/v1", None).await;
    expect_eq!(list_status, StatusCode::OK);
    expect_eq!(list_json, json!([]));

    let (del_status, del_headers, _) = server
        .http1_raw(
            Method::DELETE,
            "/emulator/v1/usage-summary",
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(del_status, StatusCode::METHOD_NOT_ALLOWED);
    expect_eq!(del_headers[header::ALLOW], "GET, HEAD");

    let (_, _, init_json) = server.fetch_usage_summary("").await;
    expect_eq!(init_json["metadata"]["schemaVersion"], 1);
    expect_eq!(init_json["metadata"]["containsResourceNames"], true);
    expect_eq!(
        init_json["metadata"]["config"],
        json!({
            "defaultEnterprise": true,
            "longContentionTimeout": false,
            "writeTimeoutMs": 2000,
            "readTimeoutMs": 5000,
            "transactionIdleTimeoutMs": 60000,
            "transactionMaxLifetimeMs": 270000,
        })
    );
    let (init_dbs, init_grpc) = decode_summary_parts(&init_json);
    assert!(init_dbs.is_empty());
    assert_eq!(init_grpc, GrpcRpcSnapshot::default());

    // 2. Drive unary RPCs (ok + errors) and an unrecognized gRPC path (`other`).
    let (parent, collection_id, document_id) = split_doc_parent_collection_id("rpc/d1");
    client
        .create_document(CreateDocumentRequest {
            parent,
            collection_id,
            document_id,
            document: Some(Document {
                name: String::new(),
                fields: fields!({ "v": 1i64 }),
                create_time: None,
                update_time: None,
            }),
            mask: None,
            request_options: None,
        })
        .await
        .unwrap();

    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: doc_path("rpc/d2"),
                fields: fields!({ "v": 2i64 }),
                create_time: None,
                update_time: None,
            }),
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    client
        .get_document(GetDocumentRequest {
            name: doc_path("rpc/d1"),
            mask: None,
            consistency_selector: None,
            request_options: None,
        })
        .await
        .unwrap();
    assert_status_code(
        client
            .get_document(GetDocumentRequest {
                name: doc_path("rpc/missing"),
                mask: None,
                consistency_selector: None,
                request_options: None,
            })
            .await,
        Code::NotFound,
    );

    let (list_parent, list_col) = split_parent_and_collection("rpc");
    client
        .list_documents(ListDocumentsRequest {
            parent: list_parent,
            collection_id: list_col,
            page_size: 10,
            page_token: String::new(),
            order_by: String::new(),
            mask: None,
            show_missing: false,
            consistency_selector: None,
            request_options: None,
        })
        .await
        .unwrap();

    client
        .list_collection_ids(ListCollectionIdsRequest {
            parent: DOCUMENTS_ROOT.to_string(),
            page_size: 10,
            page_token: String::new(),
            consistency_selector: None,
            request_options: None,
        })
        .await
        .unwrap();

    let rb_txn = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;
    client
        .rollback(RollbackRequest {
            database: DATABASE_ROOT.to_string(),
            transaction: rb_txn,
            request_options: None,
        })
        .await
        .unwrap();

    let cm_txn = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;
    client
        .commit(CommitRequest {
            database: DATABASE_ROOT.to_string(),
            writes: vec![upsert_write(doc_path("rpc/d3"), fields!({ "v": 3i64 }))],
            transaction: cm_txn,
            request_options: None,
        })
        .await
        .unwrap();

    client
        .delete_document(DeleteDocumentRequest {
            name: doc_path("rpc/d3"),
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    client
        .batch_write(BatchWriteRequest {
            database: DATABASE_ROOT.to_string(),
            writes: vec![upsert_write(doc_path("rpc/d4"), fields!({ "v": 4i64 }))],
            labels: HashMap::new(),
            request_options: None,
        })
        .await
        .unwrap();

    assert_status_code(
        client
            .partition_query(PartitionQueryRequest {
                parent: DOCUMENTS_ROOT.to_string(),
                query_type: None,
                partition_count: 1,
                page_token: String::new(),
                page_size: 0,
                consistency_selector: None,
                request_options: None,
            })
            .await,
        Code::Unimplemented,
    );

    // Send a raw gRPC HTTP/2 request to an unknown path to exercise `other`.
    let unknown_req = http::Request::builder()
        .method(Method::POST)
        .uri("/google.firestore.v1.Firestore/UnknownRpc")
        .header(header::CONTENT_TYPE, "application/grpc")
        .body(tonic::body::Body::new(Empty::<Bytes>::new()))
        .unwrap();
    let unknown_resp = server
        .channel
        .clone()
        .oneshot(unknown_req)
        .await
        .expect("send unknown gRPC path");
    expect_eq!(unknown_resp.status(), StatusCode::OK);
    let _unknown_collected = unknown_resp.into_body().collect().await.unwrap();

    // 3. Drive server-streaming RPCs (RunQuery ok + error, BatchGetDocuments, RunAggregationQuery,
    //    ExecutePipeline).
    let rq_ok = collect_run_query(
        client
            .run_query(RunQueryRequest {
                parent: DOCUMENTS_ROOT.to_string(),
                query_type: Some(run_query_request::QueryType::StructuredQuery(
                    StructuredQuery {
                        from: vec![CollectionSelector {
                            collection_id:   "rpc".to_string(),
                            all_descendants: false,
                        }],
                        ..Default::default()
                    },
                )),
                consistency_selector: None,
                explain_options: None,
                request_options: None,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    expect_eq!(rq_ok.documents.len(), 3);

    let rq_err = collect_run_query(
        client
            .run_query(RunQueryRequest {
                parent: DOCUMENTS_ROOT.to_string(),
                query_type: Some(run_query_request::QueryType::StructuredQuery(
                    StructuredQuery {
                        from: vec![CollectionSelector {
                            collection_id:   "rpc".to_string(),
                            all_descendants: false,
                        }],
                        ..Default::default()
                    },
                )),
                consistency_selector: Some(run_query_request::ConsistencySelector::Transaction(
                    b"bad-txn-id".to_vec(),
                )),
                explain_options: None,
                request_options: None,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await;
    assert_status_code(rq_err, Code::InvalidArgument);

    let bg_out = collect_batch_get(
        client
            .batch_get_documents(BatchGetDocumentsRequest {
                database: DATABASE_ROOT.to_string(),
                documents: vec![doc_path("rpc/d1"), doc_path("rpc/missing")],
                mask: None,
                consistency_selector: None,
                request_options: None,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    expect_eq!(bg_out.found_docs().len(), 1);
    expect_eq!(bg_out.missing_names().len(), 1);

    let agg_out = collect_aggregation(
        client
            .run_aggregation_query(RunAggregationQueryRequest {
                parent: DOCUMENTS_ROOT.to_string(),
                query_type: Some(
                    run_aggregation_query_request::QueryType::StructuredAggregationQuery(
                        StructuredAggregationQuery {
                            aggregations: vec![Aggregation {
                                alias:    "cnt".to_string(),
                                operator: Some(aggregation::Operator::Count(
                                    aggregation::Count { up_to: None },
                                )),
                            }],
                            query_type:   Some(
                                googleapis::google::firestore::v1::structured_aggregation_query::QueryType::StructuredQuery(
                                    StructuredQuery {
                                        from: vec![CollectionSelector {
                                            collection_id:   "rpc".to_string(),
                                            all_descendants: false,
                                        }],
                                        ..Default::default()
                                    },
                                ),
                            ),
                        },
                    ),
                ),
                consistency_selector: None,
                explain_options: None,
                request_options: None,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    expect_eq!(agg_out.fields["cnt"].as_integer(), Some(3));

    let pipe_out = collect_pipeline(
        client
            .execute_pipeline(ExecutePipelineRequest {
                database: DATABASE_ROOT.to_string(),
                pipeline_type: Some(PipelineType::StructuredPipeline(
                    PipelineSpec::collection("rpc").into_structured(),
                )),
                consistency_selector: None,
                auto_commit_transaction: false,
                request_options: None,
            })
            .await
            .unwrap()
            .into_inner(),
    )
    .await
    .unwrap();
    expect_eq!(pipe_out.results.len(), 3);

    // 4. Bidirectional Listen: `inFlight == 2` and `activeListeners == 2` while subscribed; abrupt
    //    client disconnect on a dedicated Listen TCP proxy records `cancelled == 1`; closing
    //    request stream cleanly on `stream2` records `ok == 1`.
    let proxy_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral proxy port");
    let proxy_addr = proxy_listener.local_addr().expect("proxy local_addr");
    let target_addr = server.addr;
    let proxy_task = tokio::spawn(async move {
        if let Ok((mut client_io, _)) = proxy_listener.accept().await
            && let Ok(mut server_io) = TcpStream::connect(target_addr).await
        {
            let _unused = tokio::io::copy_bidirectional(&mut client_io, &mut server_io).await;
        }
    });
    let c1 = connect_channel(proxy_addr).await;
    let mut client1 = FirestoreClient::new(c1.clone());
    let (tx1, stream1) = open_listen(&mut client1, "rpc/d1").await;
    let (tx2, mut stream2) = open_listen(&mut client, "rpc/d2").await;

    let (_, _, live_json) = server.fetch_usage_summary("").await;
    let (live_dbs, live_grpc) = decode_summary_parts(&live_json);
    expect_eq!(live_dbs.len(), 1);
    expect_eq!(live_dbs[0].active_listeners, 2);
    expect_eq!(
        live_grpc.listen,
        RpcOutcomeCounts {
            ok: 0,
            error: 0,
            cancelled: 0,
            in_flight: 2,
        }
    );
    expect_eq!(
        live_grpc.create_document,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.update_document,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.get_document,
        RpcOutcomeCounts {
            ok: 1,
            error: 1,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.list_documents,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.list_collection_ids,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.begin_transaction,
        RpcOutcomeCounts {
            ok: 2,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.rollback,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.commit,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.delete_document,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.batch_write,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.partition_query,
        RpcOutcomeCounts {
            ok: 0,
            error: 1,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.run_query,
        RpcOutcomeCounts {
            ok: 1,
            error: 1,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.batch_get_documents,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.run_aggregation_query,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.execute_pipeline,
        RpcOutcomeCounts {
            ok: 1,
            error: 0,
            cancelled: 0,
            in_flight: 0,
        }
    );
    expect_eq!(
        live_grpc.other,
        RpcOutcomeCounts {
            ok: 0,
            error: 1,
            cancelled: 0,
            in_flight: 0,
        }
    );

    // Abort the TCP proxy (and drop client1 handles) while keeping `tx1` open so the server
    // observes an abrupt mid-stream disconnect before any request EOF (`cancelled == 1`).
    proxy_task.abort();
    drop(proxy_task.await);
    drop(stream1);
    drop(client1);
    drop(c1);

    let mut saw_cancel = false;
    let mut last_listen = RpcOutcomeCounts::default();
    let mut last_active = usize::MAX;
    for _ in 0..100 {
        let (_, _, json) = server.fetch_usage_summary("").await;
        let (dbs, grpc) = decode_summary_parts(&json);
        last_listen = grpc.listen;
        last_active = dbs[0].active_listeners;
        if grpc.listen.cancelled == 1 && grpc.listen.in_flight == 1 && dbs[0].active_listeners == 1
        {
            saw_cancel = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        saw_cancel,
        "Listen client drop did not record cancelled == 1 (last_listen={last_listen:?}, \
         last_active={last_active})"
    );
    drop(tx1);

    // Close stream2 outbound request channel cleanly and drain response EOF -> `ok == 1`.
    drop(tx2);
    while let Some(_frame) = tokio::time::timeout(Duration::from_secs(2), stream2.message())
        .await
        .expect("stream2 EOF within 2s")
        .expect("stream2 closed cleanly without error")
    {}

    let mut saw_clean_close = false;
    for _ in 0..100 {
        let (_, _, json) = server.fetch_usage_summary("").await;
        let (dbs, grpc) = decode_summary_parts(&json);
        if grpc.listen
            == (RpcOutcomeCounts {
                ok: 1,
                error: 0,
                cancelled: 1,
                in_flight: 0,
            })
            && dbs[0].active_listeners == 0
        {
            saw_clean_close = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        saw_clean_close,
        "Listen clean EOF did not update ok == 1 and activeListeners == 0"
    );

    drop(client);
    server.shutdown().await;
}

#[gtest]
#[tokio::test]
async fn e2e_contention_committing_and_clear_import_monotonicity() {
    let server = MultiplexServer::start(TestEnv::new()).await;
    let mut client = server.grpc();

    // Seed Standard `(default)` database and Enterprise `ent` database.
    for rel in ["c/seed", "c/wound", "c/commit_block"] {
        client
            .update_document(UpdateDocumentRequest {
                document: Some(Document {
                    name: doc_path(rel),
                    fields: fields!({ "v": 0i64 }),
                    create_time: None,
                    update_time: None,
                }),
                update_mask: None,
                mask: None,
                current_document: None,
                request_options: None,
            })
            .await
            .unwrap();
    }

    let ent_db_root = "projects/test-project/databases/ent";
    let ent_docs_root = format!("{ent_db_root}/documents");
    let (patch_status, _, _) = server
        .http1_json(
            Method::PATCH,
            &format!("/v1/{ent_db_root}"),
            Some(&json!({
                "databaseEdition": "ENTERPRISE",
                "concurrencyMode": "OPTIMISTIC"
            })),
        )
        .await;
    expect_eq!(patch_status, StatusCode::OK);
    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: format!("{ent_docs_root}/q/o1"),
                fields: fields!({ "v": 1i64 }),
                create_time: None,
                update_time: None,
            }),
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    // 1. TxnSlot::Committing visibility + Standard upgrade abort: `t1` and `t2` both read
    //    `c/commit_block`, then `t2` initiates Commit and parks in `TxnSlot::Committing {
    //    pessimistic: true }` waiting behind `t1`'s read lock.
    let t1_id = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;
    let t2_id = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;

    client
        .get_document(GetDocumentRequest {
            name: doc_path("c/commit_block"),
            mask: None,
            consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                t1_id.clone(),
            )),
            request_options: None,
        })
        .await
        .unwrap();
    client
        .get_document(GetDocumentRequest {
            name: doc_path("c/commit_block"),
            mask: None,
            consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                t2_id.clone(),
            )),
            request_options: None,
        })
        .await
        .unwrap();

    let mut commit_client = server.grpc();
    let t2_commit = tokio::spawn(async move {
        commit_client
            .commit(CommitRequest {
                database: DATABASE_ROOT.to_string(),
                writes: vec![upsert_write(
                    doc_path("c/commit_block"),
                    fields!({ "v": 2i64 }),
                )],
                transaction: t2_id,
                request_options: None,
            })
            .await
    });

    // Wait deterministically via `/emulator/v1/contention` until `t2` is parked as a waiter (which
    // guarantees `take_for_commit` already transitioned `t2` to `TxnSlot::Committing`).
    let mut t2_parked = false;
    for _ in 0..100 {
        let (st, _, contention_json) = server
            .http1_json(Method::GET, "/emulator/v1/contention", None)
            .await;
        expect_eq!(st, StatusCode::OK);
        if contention_json["databases"]
            .as_array()
            .and_then(|dbs| dbs.iter().find(|d| d["database"] == DOCUMENTS_ROOT))
            .is_some_and(|db| {
                db["totalContendedDocuments"] == 1
                    && db["contendedDocuments"][0]["waiterCount"] == 1
            })
        {
            t2_parked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        t2_parked,
        "t2 commit did not park in LockTable within 500ms"
    );

    let (_, _, committing_json) = server
        .fetch_usage_summary(&format!("database={DATABASE_ROOT}"))
        .await;
    let (committing_dbs, committing_grpc) = decode_summary_parts(&committing_json);
    expect_eq!(committing_dbs.len(), 1);
    expect_eq!(committing_dbs[0].active_transactions, 2);
    expect_eq!(committing_dbs[0].active_pessimistic_transactions, 2);
    expect_eq!(committing_dbs[0].contended_documents, 1);
    expect_eq!(committing_grpc.commit.in_flight, 1);

    // Committing `t1` lets `t2` wake and fail with upgrade contention abort.
    client
        .commit(CommitRequest {
            database: DATABASE_ROOT.to_string(),
            writes: vec![upsert_write(
                doc_path("c/commit_block"),
                fields!({ "v": 1i64 }),
            )],
            transaction: t1_id,
            request_options: None,
        })
        .await
        .unwrap();
    assert_status_code(t2_commit.await.unwrap(), Code::Aborted);

    // 2. Standard Wound-Wait (`older` wounds `younger`).
    let older_id = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;
    client
        .get_document(GetDocumentRequest {
            name: doc_path("c/seed"),
            mask: None,
            consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                older_id.clone(),
            )),
            request_options: None,
        })
        .await
        .unwrap();
    let younger_id = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;
    client
        .get_document(GetDocumentRequest {
            name: doc_path("c/wound"),
            mask: None,
            consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                younger_id.clone(),
            )),
            request_options: None,
        })
        .await
        .unwrap();
    client
        .commit(CommitRequest {
            database: DATABASE_ROOT.to_string(),
            writes: vec![upsert_write(doc_path("c/wound"), fields!({ "v": 10i64 }))],
            transaction: older_id,
            request_options: None,
        })
        .await
        .unwrap();
    assert_status_code(
        client
            .get_document(GetDocumentRequest {
                name: doc_path("c/wound"),
                mask: None,
                consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                    younger_id,
                )),
                request_options: None,
            })
            .await,
        Code::Aborted,
    );

    // 3. Enterprise OptimisticWriteSkew abort.
    let opt_id = client
        .begin_transaction(BeginTransactionRequest {
            database: ent_db_root.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;
    client
        .get_document(GetDocumentRequest {
            name: format!("{ent_docs_root}/q/o1"),
            mask: None,
            consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                opt_id.clone(),
            )),
            request_options: None,
        })
        .await
        .unwrap();
    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: format!("{ent_docs_root}/q/o1"),
                fields: fields!({ "v": 2i64 }),
                create_time: None,
                update_time: None,
            }),
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();
    assert_status_code(
        client
            .commit(CommitRequest {
                database: ent_db_root.to_string(),
                writes: vec![upsert_write(
                    format!("{ent_docs_root}/q/o2"),
                    fields!({ "v": 99i64 }),
                )],
                transaction: opt_id,
                request_options: None,
            })
            .await,
        Code::Aborted,
    );

    // 4. Export `.fsemu`, clear `(default)`, import `.fsemu`, clear both DBs, reset contention UI,
    //    and confirm all monotonic totals survive.
    let (exp_status, _, snapshot_bytes) = server
        .http1_raw(Method::GET, "/emulator/v1/export", None, Bytes::new())
        .await;
    expect_eq!(exp_status, StatusCode::OK);
    assert!(!snapshot_bytes.is_empty());

    let (clr1_status, _, _) = server
        .http1_raw(
            Method::DELETE,
            &format!("/emulator/v1/{DOCUMENTS_ROOT}"),
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(clr1_status, StatusCode::OK);

    let (imp_status, _, _) = server
        .http1_raw(
            Method::POST,
            "/emulator/v1/import",
            Some("application/octet-stream"),
            snapshot_bytes,
        )
        .await;
    expect_eq!(imp_status, StatusCode::OK);

    let (clr2_status, _, _) = server
        .http1_raw(
            Method::DELETE,
            &format!("/emulator/v1/{DOCUMENTS_ROOT}"),
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(clr2_status, StatusCode::OK);
    let (clr3_status, _, _) = server
        .http1_raw(
            Method::DELETE,
            &format!("/emulator/v1/{ent_docs_root}"),
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(clr3_status, StatusCode::OK);
    let (del_cont_status, _, _) = server
        .http1_raw(
            Method::DELETE,
            "/emulator/v1/contention",
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(del_cont_status, StatusCode::OK);

    let (_, _, final_json) = server.fetch_usage_summary("").await;
    let (final_dbs, _) = decode_summary_parts(&final_json);
    assert!(final_dbs.is_empty());
    expect_eq!(final_json["cumulativeSinceBoot"]["databaseClearsTotal"], 3);
    expect_eq!(final_json["cumulativeSinceBoot"]["importsTotal"], 1);
    expect_eq!(
        final_json["cumulativeSinceBoot"]["contention"],
        json!({
            "woundsTotal": 1,
            "timeoutsTotal": 0,
            "upgradeAbortsTotal": 1,
            "writeBatchRetriesTotal": 0,
            "optimisticWriteSkewAbortsTotal": 1,
            "expiredTransactionsTotal": 0,
        })
    );

    drop(client);
    server.shutdown().await;
}

#[gtest]
#[tokio::test]
async fn e2e_transaction_expiry_reaping_under_database_filter_and_clear_monotonicity() {
    let server = MultiplexServer::start(
        TestEnv::new().transaction_timeouts(Duration::from_millis(250), Duration::from_secs(10)),
    )
    .await;
    let mut client = server.grpc();

    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: doc_path("c/seed"),
                fields: fields!({ "v": 0i64 }),
                create_time: None,
                update_time: None,
            }),
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    let ent_db_root = "projects/test-project/databases/ent";
    let ent_docs_root = format!("{ent_db_root}/documents");
    let (patch_status, _, _) = server
        .http1_json(
            Method::PATCH,
            &format!("/v1/{ent_db_root}"),
            Some(&json!({
                "databaseEdition": "ENTERPRISE",
                "concurrencyMode": "OPTIMISTIC"
            })),
        )
        .await;
    expect_eq!(patch_status, StatusCode::OK);
    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: format!("{ent_docs_root}/q/o1"),
                fields: fields!({ "v": 1i64 }),
                create_time: None,
                update_time: None,
            }),
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    let _unused_std_exp = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap();
    let _unused_ent_exp = client
        .begin_transaction(BeginTransactionRequest {
            database: ent_db_root.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(320)).await;

    let (filtered_headers, _, filtered_json) = server
        .fetch_usage_summary(&format!("database={DATABASE_ROOT}"))
        .await;
    let filtered_disp = filtered_headers[header::CONTENT_DISPOSITION]
        .to_str()
        .unwrap();
    assert!(
        filtered_disp.starts_with("inline; filename=\"test-project-_default_-usage-summary-"),
        "expected single-DB filename, got {filtered_disp}"
    );
    let (filtered_dbs, _) = decode_summary_parts(&filtered_json);
    expect_eq!(filtered_dbs.len(), 1);
    expect_eq!(filtered_dbs[0].name.to_string(), DOCUMENTS_ROOT);
    expect_eq!(filtered_dbs[0].active_transactions, 0);
    expect_eq!(
        filtered_json["cumulativeSinceBoot"]["contention"]["expiredTransactionsTotal"],
        2
    );

    let (clr1_status, _, _) = server
        .http1_raw(
            Method::DELETE,
            &format!("/emulator/v1/{DOCUMENTS_ROOT}"),
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(clr1_status, StatusCode::OK);
    let (clr2_status, _, _) = server
        .http1_raw(
            Method::DELETE,
            &format!("/emulator/v1/{ent_docs_root}"),
            None,
            Bytes::new(),
        )
        .await;
    expect_eq!(clr2_status, StatusCode::OK);

    let (_, _, final_json) = server.fetch_usage_summary("").await;
    let (final_dbs, _) = decode_summary_parts(&final_json);
    assert!(final_dbs.is_empty());
    expect_eq!(final_json["cumulativeSinceBoot"]["databaseClearsTotal"], 2);
    expect_eq!(
        final_json["cumulativeSinceBoot"]["contention"]["expiredTransactionsTotal"],
        2
    );

    drop(client);
    server.shutdown().await;
}

#[gtest]
#[tokio::test]
async fn e2e_pointer_dedup_deep_cloned_headroom_template_folding_and_privacy() {
    let server = MultiplexServer::start(TestEnv::new()).await;
    let mut client = server.grpc();

    const BIG_BLOB_LEN: usize = 950 * 1024;
    const INNER_BLOB_LEN: usize = 1024;
    const INNER_STR: &str = "secret_nested_string_value_xyz";
    const TITLE_STR: &str = "secret_title_alpha";
    const USER_BIO: &str = "secret_user_field";
    const BOB_NOTE: &str = "secret_bob_order";

    let alice_parent = "users/alice_secret_doc_id";
    let alice_order = "users/alice_secret_doc_id/orders/order_secret_99";
    let bob_order = "users/bob_secret_doc_id/orders/order_secret_88";

    // Seed parent doc and initial version (v1) of `alice_order` with ~950 KiB blob + nested map
    // holding a 1536-dim vector & inner blob + top-level 768-dim vector.
    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: doc_path(alice_parent),
                fields: fields!({ "bio": USER_BIO }),
                create_time: None,
                update_time: None,
            }),
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    let v1_fields = HashMap::from([
        (
            "blob".to_string(),
            Value::bytes(Bytes::from(vec![0xABu8; BIG_BLOB_LEN])),
        ),
        (
            "nested_map".to_string(),
            Value::map(HashMap::from([
                ("inner_vec".to_string(), Value::vector(vec![0.5f64; 1536])),
                (
                    "inner_blob".to_string(),
                    Value::bytes(Bytes::from(vec![0xCDu8; INNER_BLOB_LEN])),
                ),
                ("inner_str".to_string(), Value::string(INNER_STR)),
            ])),
        ),
        ("top_vec".to_string(), Value::vector(vec![1.0f64; 768])),
        ("title".to_string(), Value::string(TITLE_STR)),
        ("counter".to_string(), Value::integer(1)),
    ]);
    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: doc_path(alice_order),
                fields: v1_fields,
                create_time: None,
                update_time: None,
            }),
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    // Trigger a Wound-Wait ContentionEvent directly on `alice_order` while advancing to v2 via
    // masked Commit (`counter = 2`), keeping large blobs & vectors pointer-shared via
    // `apply_updates`.
    let older_id = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;
    client
        .get_document(GetDocumentRequest {
            name: doc_path(alice_parent),
            mask: None,
            consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                older_id.clone(),
            )),
            request_options: None,
        })
        .await
        .unwrap();

    let younger_id = client
        .begin_transaction(BeginTransactionRequest {
            database: DATABASE_ROOT.to_string(),
            options: Some(TransactionOptions::READ_WRITE),
            request_options: None,
        })
        .await
        .unwrap()
        .into_inner()
        .transaction;
    client
        .get_document(GetDocumentRequest {
            name: doc_path(alice_order),
            mask: None,
            consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                younger_id.clone(),
            )),
            request_options: None,
        })
        .await
        .unwrap();

    client
        .commit(CommitRequest {
            database: DATABASE_ROOT.to_string(),
            writes: vec![Write {
                update_mask: Some(doc_mask(["counter"])),
                update_transforms: vec![],
                current_document: None,
                operation: Some(write::Operation::Update(Document {
                    name: doc_path(alice_order),
                    fields: fields!({ "counter": 2i64 }),
                    create_time: None,
                    update_time: None,
                })),
            }],
            transaction: older_id,
            request_options: None,
        })
        .await
        .unwrap();
    assert_status_code(
        client
            .get_document(GetDocumentRequest {
                name: doc_path(alice_order),
                mask: None,
                consistency_selector: Some(get_document_request::ConsistencySelector::Transaction(
                    younger_id,
                )),
                request_options: None,
            })
            .await,
        Code::Aborted,
    );

    // Advance to v3 via masked UpdateDocument (`counter = 3`).
    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: doc_path(alice_order),
                fields: fields!({ "counter": 3i64 }),
                create_time: None,
                update_time: None,
            }),
            update_mask: Some(doc_mask(["counter"])),
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    // Seed second subcollection instance `bob_order` with a distinct 768-dim vector.
    client
        .update_document(UpdateDocumentRequest {
            document: Some(Document {
                name: doc_path(bob_order),
                fields: HashMap::from([
                    ("vec".to_string(), Value::vector(vec![2.0f64; 768])),
                    ("note".to_string(), Value::string(BOB_NOTE)),
                ]),
                create_time: None,
                update_time: None,
            }),
            update_mask: None,
            mask: None,
            current_document: None,
            request_options: None,
        })
        .await
        .unwrap();

    // Confirm ContentionHistory actually recorded concrete docName and txnId.
    let (cont_status, _, contention_json) = server
        .http1_json(Method::GET, "/emulator/v1/contention", None)
        .await;
    expect_eq!(cont_status, StatusCode::OK);
    let event = &contention_json["databases"][0]["recentEvents"][0];
    let leaked_doc_name = event["docName"].as_str().expect("ContentionEvent.docName");
    let leaked_txn_id = event["txnId"].as_str().expect("ContentionEvent.txnId");
    assert!(leaked_doc_name.contains("alice_secret_doc_id"));

    // Fetch live usage summary (raw JSON text + typed structs).
    let (_, raw_json_text, summary_json) = server.fetch_usage_summary("").await;
    expect_eq!(summary_json["metadata"]["containsResourceNames"], true);
    let (dbs, _) = decode_summary_parts(&summary_json);
    expect_eq!(dbs.len(), 1);
    let db = &dbs[0];
    expect_eq!(db.collection_template_count, 2);
    expect_eq!(db.collection_instances, 3);

    let users_tpl = db
        .collections
        .iter()
        .find(|c| c.path_template == "users")
        .expect("users template");
    expect_eq!(users_tpl.collection_instances, 1);
    expect_eq!(users_tpl.live_documents, 1);

    let orders_tpl = db
        .collections
        .iter()
        .find(|c| c.path_template == "users/{doc}/orders")
        .expect("users/{doc}/orders template");
    expect_eq!(orders_tpl.collection_instances, 2);
    expect_eq!(orders_tpl.live_documents, 2);
    expect_eq!(orders_tpl.stored_versions, 4);

    // Pointer-deduplicated Bytes across 3 MVCC versions of `alice_order`.
    expect_eq!(orders_tpl.all_versions_payload.by_value_type.bytes.count, 6);
    expect_eq!(
        orders_tpl
            .all_versions_payload
            .by_value_type
            .bytes
            .logical_bytes,
        3 * (BIG_BLOB_LEN + INNER_BLOB_LEN) as u64
    );
    expect_eq!(orders_tpl.all_versions_payload.unique_bytes_blobs, 2);
    expect_eq!(
        orders_tpl.all_versions_payload.unique_bytes_backing_bytes,
        (BIG_BLOB_LEN + INNER_BLOB_LEN) as u64
    );
    expect_eq!(orders_tpl.live_payload.unique_bytes_blobs, 2);
    expect_eq!(
        orders_tpl.live_payload.unique_bytes_backing_bytes,
        (BIG_BLOB_LEN + INNER_BLOB_LEN) as u64
    );

    // Pointer-deduplicated Arc<[f64]> vectors and sparse vectorDimensions histogram.
    expect_eq!(orders_tpl.all_versions_payload.unique_vectors, 3);
    expect_eq!(
        orders_tpl.all_versions_payload.unique_vector_backing_bytes,
        ((1536 + 768 + 768) * 8) as u64
    );
    expect_eq!(
        orders_tpl.all_versions_payload.vector_dimensions,
        BTreeMap::from([(768usize, 4u64), (1536usize, 3u64)])
    );
    expect_eq!(
        orders_tpl.live_payload.vector_dimensions,
        BTreeMap::from([(768usize, 2u64), (1536usize, 1u64)])
    );

    // Adjacent-version comparisons: `comparedDeepClonedLogicalBytes` and
    // `unchangedDeepClonedLogicalBytes` exclude both top-level and nested refcount-backed
    // `BytesValue` and `VectorValue` payloads (`blob`, `top_vec`, `inner_blob`, `inner_vec`).
    let expected_per_transition_logical: u64 = ("blob".len() + BIG_BLOB_LEN) as u64
        + ("nested_map".len()
            + "inner_vec".len()
            + 1536 * 8
            + "inner_blob".len()
            + INNER_BLOB_LEN
            + "inner_str".len()
            + INNER_STR.len()) as u64
        + ("top_vec".len() + 768 * 8) as u64
        + ("title".len() + TITLE_STR.len()) as u64
        + ("counter".len() + 8) as u64;
    let expected_counter_bytes: u64 = ("counter".len() + 8) as u64;
    let expected_per_transition_deep_cloned: u64 = "blob".len() as u64
        + ("nested_map".len()
            + "inner_vec".len()
            + "inner_blob".len()
            + "inner_str".len()
            + INNER_STR.len()) as u64
        + "top_vec".len() as u64
        + ("title".len() + TITLE_STR.len()) as u64
        + expected_counter_bytes;

    expect_eq!(
        orders_tpl.adjacent_version_comparisons.compared_transitions,
        2
    );
    expect_eq!(orders_tpl.adjacent_version_comparisons.compared_fields, 10);
    expect_eq!(orders_tpl.adjacent_version_comparisons.unchanged_fields, 8);
    expect_eq!(
        orders_tpl
            .adjacent_version_comparisons
            .compared_logical_bytes,
        2 * expected_per_transition_logical
    );
    expect_eq!(
        orders_tpl
            .adjacent_version_comparisons
            .unchanged_logical_bytes,
        2 * (expected_per_transition_logical - expected_counter_bytes)
    );
    expect_eq!(
        orders_tpl
            .adjacent_version_comparisons
            .compared_deep_cloned_logical_bytes,
        2 * expected_per_transition_deep_cloned
    );
    expect_eq!(
        orders_tpl
            .adjacent_version_comparisons
            .unchanged_deep_cloned_logical_bytes,
        2 * (expected_per_transition_deep_cloned - expected_counter_bytes)
    );

    // Privacy assertions on raw JSON output: zero doc IDs, field values, or ContentionEvent IDs.
    for forbidden in [
        "alice_secret_doc_id",
        "bob_secret_doc_id",
        "order_secret_99",
        "order_secret_88",
        USER_BIO,
        INNER_STR,
        TITLE_STR,
        BOB_NOTE,
        leaked_doc_name,
        leaked_txn_id,
        "recentEvents",
        "sessionId",
        "txnId",
    ] {
        assert!(
            !raw_json_text.contains(forbidden),
            "usage summary raw JSON leaked forbidden token {forbidden:?}"
        );
    }

    drop(client);
    server.shutdown().await;
}

#[gtest]
#[tokio::test]
async fn e2e_concurrent_fast_writers_during_large_scan_and_tcp_disconnect_releases_permit() {
    let server = MultiplexServer::start(TestEnv::new()).await; // Timeouts::FAST (2s write timeout)
    let mut client = server.grpc();

    // 1. Seed a multi-thousand-revision MVCC workload (`400` docs x `40` revisions = `16,000`
    //    stored versions, each with a 96-element string array so scanning does non-trivial work).
    const DOC_COUNT: usize = 400;
    const REVISIONS: usize = 40;
    let payload_array = Value::array(
        (0..96)
            .map(|i| Value::string(format!("elem_{i:02}_padding_value")))
            .collect(),
    );
    for rev in 0..REVISIONS {
        let writes: Vec<Write> = (0..DOC_COUNT)
            .map(|d| {
                upsert_write(
                    doc_path(&format!("heavy/d{d:03}")),
                    HashMap::from([
                        ("rev".to_string(), Value::integer(rev as i64)),
                        ("items".to_string(), payload_array.clone()),
                    ]),
                )
            })
            .collect();
        client
            .commit(CommitRequest {
                database: DATABASE_ROOT.to_string(),
                writes,
                transaction: Vec::new(),
                request_options: None,
            })
            .await
            .expect("seed MVCC revision batch");
    }

    // 2. Drive concurrent `Timeouts::FAST` writers across scanned and hot docs while scanning.
    let stop_writers = Arc::new(AtomicBool::new(false));
    let completed_writes = Arc::new(AtomicU64::new(0));
    let mut writer_tasks = Vec::new();
    for worker_id in 0..4usize {
        let mut w_client = server.grpc();
        let stop = Arc::clone(&stop_writers);
        let done = Arc::clone(&completed_writes);
        writer_tasks.push(tokio::spawn(async move {
            let mut step = 0i64;
            while !stop.load(Ordering::Relaxed) {
                step += 1;
                w_client
                    .commit(CommitRequest {
                        database: DATABASE_ROOT.to_string(),
                        writes: vec![
                            upsert_write(
                                doc_path(&format!("hot/w{worker_id}")),
                                fields!({ "step": step }),
                            ),
                            upsert_write(
                                doc_path(&format!("heavy/d{worker_id:03}")),
                                fields!({ "rev": 1000 + step }),
                            ),
                        ],
                        transaction: Vec::new(),
                        request_options: None,
                    })
                    .await
                    .unwrap_or_else(|status| {
                        panic!("concurrent FAST writer {worker_id} failed at step {step}: {status}")
                    });
                done.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    let warmup_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while completed_writes.load(Ordering::Relaxed) < 20 {
        assert!(
            !writer_tasks.iter().any(JoinHandle::is_finished),
            "writer task exited unexpectedly during warmup"
        );
        assert!(
            tokio::time::Instant::now() < warmup_deadline,
            "timed out waiting for 20 concurrent warmup writes (completed={})",
            completed_writes.load(Ordering::Relaxed)
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let (_, _, scan_json) = server.fetch_usage_summary("").await;
    let (scan_dbs, _) = decode_summary_parts(&scan_json);
    assert!(scan_dbs[0].stored_versions >= (DOC_COUNT * REVISIONS) as u64);

    stop_writers.store(true, Ordering::Relaxed);
    for task in writer_tasks {
        task.await.expect("writer task exited without error");
    }
    assert!(completed_writes.load(Ordering::Relaxed) >= 20);

    // 3. Mid-scan live TCP disconnect (HTTP/2 RST_STREAM) cancels blocking worker and releases
    //    single-flight permit cleanly.
    let mut h2_client = server.channel.clone();
    let addr = server.addr;
    let mut active_req = None;
    let mut saw_conflict = false;
    for _ in 0..5 {
        h2_client.ready().await.unwrap();
        let req1 = http::Request::builder()
            .method(Method::GET)
            .uri("/emulator/v1/usage-summary")
            .body(tonic::body::Body::new(Empty::<Bytes>::new()))
            .unwrap();
        let mut req1_fut = Box::pin(h2_client.call(req1));

        // Phase A: poll `req1_fut` until the server actually acquires the single-flight permit.
        // If `req1_fut` finishes cleanly before our observation poll runs, retry the attempt.
        let acquired = tokio::select! {
            biased;
            res = &mut req1_fut => {
                let resp = res.expect("HTTP/2 usage-summary request should succeed before probe starts");
                expect_eq!(resp.status(), StatusCode::OK);
                false
            }
            ready = async {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
                tokio::task::yield_now().await;
                while !server.project.is_usage_summary_active() {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "timed out waiting for first scan to acquire usage_summary permit"
                    );
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                true
            } => ready,
        };
        if !acquired {
            continue;
        }

        // Phase B: with `req1_fut` holding the permit, an overlapping HTTP/1.1 GET must receive
        // `409 Conflict` (`ABORTED`) while `req1_fut` remains paused mid-scan.
        enum ProbeOutcome {
            OverlapConflict,
            Req1Finished,
            ProbeSucceeded,
        }
        let outcome = tokio::select! {
            biased;
            res = &mut req1_fut => {
                let resp = res.expect("HTTP/2 usage-summary request should succeed when racing probe");
                expect_eq!(resp.status(), StatusCode::OK);
                ProbeOutcome::Req1Finished
            }
            probe = send_http1_raw(
                addr,
                Method::GET,
                "/emulator/v1/usage-summary",
                None,
                Bytes::new(),
            ) => {
                let (st, _, body) = probe;
                match st {
                    StatusCode::CONFLICT => {
                        let err_json: JsonValue = serde_json::from_slice(&body).unwrap();
                        expect_eq!(err_json["error"]["status"], "ABORTED");
                        ProbeOutcome::OverlapConflict
                    }
                    StatusCode::OK => ProbeOutcome::ProbeSucceeded,
                    other => panic!(
                        "unexpected probe status during active scan: {other}: {}",
                        String::from_utf8_lossy(&body)
                    ),
                }
            }
        };
        match outcome {
            ProbeOutcome::OverlapConflict => {
                active_req = Some(req1_fut);
                saw_conflict = true;
                break;
            }
            ProbeOutcome::ProbeSucceeded => {
                // `req1_fut` finished between our active check and the TCP probe accept.
                let resp = req1_fut.await.unwrap();
                expect_eq!(resp.status(), StatusCode::OK);
            }
            ProbeOutcome::Req1Finished => {
                // If `send_http1_raw` reached the server right as `req1_fut` completed and acquired
                // `Semaphore(1)`, wait briefly for its `CancelOnDrop` permit release before
                // retrying.
                let drain_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                while server.project.is_usage_summary_active()
                    && tokio::time::Instant::now() < drain_deadline
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
    }
    assert!(
        saw_conflict,
        "failed to observe 409 Conflict overlap while holding first HTTP/2 scan open"
    );

    // Drop the in-flight HTTP/2 response future so `h2` transmits `RST_STREAM(CANCEL)` over TCP.
    drop(active_req);
    tokio::task::yield_now().await;

    let mut recovered = false;
    for _ in 0..500 {
        let (st, _, body) = server
            .http1_raw(
                Method::GET,
                "/emulator/v1/usage-summary",
                None,
                Bytes::new(),
            )
            .await;
        match st {
            StatusCode::OK => {
                let json: JsonValue = serde_json::from_slice(&body).unwrap();
                let (dbs, _) = decode_summary_parts(&json);
                assert!(dbs[0].stored_versions >= (DOC_COUNT * REVISIONS) as u64);
                recovered = true;
                break;
            }
            StatusCode::CONFLICT => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => panic!(
                "unexpected status after mid-scan disconnect: {other}: {}",
                String::from_utf8_lossy(&body)
            ),
        }
    }
    assert!(
        recovered,
        "single-flight permit was not released after mid-scan client disconnect"
    );

    drop(h2_client);
    drop(client);
    server.shutdown().await;
}
