//! The bidirectional `Write` stream, as used by the Firebase client SDKs.

use std::collections::HashMap;

use googleapis::{
    fields,
    google::firestore::v1::{WriteRequest, WriteResponse},
};
use googletest::prelude::*;
use rstest::rstest;
use tokio::sync::mpsc;
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::{Code, Status, Streaming};

use crate::harness::{
    builders::{WriteBatchSpec, pre_exists, tf_server_timestamp},
    client::TestDb,
    env::{DATABASE_ROOT, TestEnv},
    matchers::assert_status_code,
};

struct WriteHandle {
    requests:  mpsc::Sender<WriteRequest>,
    responses: Streaming<WriteResponse>,
    token:     Vec<u8>,
}

impl WriteHandle {
    async fn open(db: &mut TestDb, first: WriteRequest) -> Result<(Self, WriteResponse), Status> {
        let (requests, rx) = mpsc::channel(16);
        requests.send(first).await.expect("open request channel");
        let responses = db
            .raw_grpc()
            .write(ReceiverStream::new(rx))
            .await
            .expect("errors are reported inside the stream")
            .into_inner();
        let mut handle = Self {
            requests,
            responses,
            token: vec![],
        };
        let opened = handle.next().await?;
        Ok((handle, opened))
    }

    async fn next(&mut self) -> Result<WriteResponse, Status> {
        let response = self.responses.message().await?.expect("open stream");
        self.token.clone_from(&response.stream_token);
        Ok(response)
    }

    async fn send(&self, writes: WriteBatchSpec) {
        self.requests
            .send(WriteRequest {
                stream_token: self.token.clone(),
                writes: writes.into_writes(),
                ..Default::default()
            })
            .await
            .expect("open request channel");
    }
}

fn handshake() -> WriteRequest {
    WriteRequest {
        database: DATABASE_ROOT.to_string(),
        ..Default::default()
    }
}

#[gtest]
#[tokio::test]
async fn commits_every_request_and_ends_cleanly_after_half_close() {
    let mut db = TestEnv::new().build_db();
    let (mut stream, opened) = WriteHandle::open(&mut db, handshake()).await.unwrap();
    expect_false!(opened.stream_id.is_empty());
    expect_false!(opened.stream_token.is_empty());
    expect_true!(opened.write_results.is_empty());
    expect_eq!(opened.commit_time, None);

    stream
        .send(
            WriteBatchSpec::new()
                .put("c/a", fields!({ "v": 1i64 }))
                .update_with(
                    "c/b",
                    fields!({}),
                    None,
                    vec![tf_server_timestamp("at")],
                    None,
                ),
        )
        .await;
    let first = stream.next().await.unwrap();
    expect_ne!(first.stream_token, opened.stream_token);
    expect_true!(first.stream_id.is_empty());
    assert_eq!(first.write_results.len(), 2);
    expect_eq!(first.write_results[0].update_time, first.commit_time);
    expect_eq!(first.write_results[1].transform_results.len(), 1);

    // Requests sent without waiting for the previous response are applied in order.
    stream
        .send(WriteBatchSpec::new().put("c/a", fields!({ "v": 2i64 })))
        .await;
    stream
        .send(WriteBatchSpec::new().put("c/a", fields!({ "v": 3i64 })))
        .await;
    let second = stream.next().await.unwrap();
    let third = stream.next().await.unwrap();
    expect_true!(first.commit_time < second.commit_time);
    expect_true!(second.commit_time < third.commit_time);
    expect_eq!(
        db.get("c/a").await.unwrap().fields["v"].as_integer(),
        Some(3)
    );

    // Shutdown of the client SDKs: an empty request with the last token, then a half-close.
    stream.send(WriteBatchSpec::new()).await;
    let WriteHandle {
        requests,
        mut responses,
        ..
    } = stream;
    drop(requests);
    let last = responses.message().await.unwrap().unwrap();
    expect_false!(last.stream_token.is_empty());
    expect_true!(last.write_results.is_empty());
    expect_true!(responses.message().await.unwrap().is_none());
}

#[gtest]
#[tokio::test]
async fn failed_commit_ends_the_stream_and_applies_nothing_after_it() {
    let mut db = TestEnv::new().build_db();
    let (mut stream, _) = WriteHandle::open(&mut db, handshake()).await.unwrap();

    stream
        .send(
            WriteBatchSpec::new()
                .put("c/sibling", fields!({ "v": 1i64 }))
                .update_with(
                    "c/missing",
                    fields!({ "v": 1i64 }),
                    None,
                    vec![],
                    Some(pre_exists(true)),
                ),
        )
        .await;
    stream
        .send(WriteBatchSpec::new().put("c/queued", fields!({ "v": 1i64 })))
        .await;
    assert_status_code(stream.next().await, Code::NotFound);
    expect_true!(stream.responses.message().await.unwrap().is_none());
    assert_status_code(db.get("c/sibling").await, Code::NotFound);
    assert_status_code(db.get("c/queued").await, Code::NotFound);

    let (mut stream, _) = WriteHandle::open(&mut db, handshake()).await.unwrap();
    stream
        .send(WriteBatchSpec::new().put("c/queued", fields!({ "v": 1i64 })))
        .await;
    stream.next().await.expect("a new stream works");
}

#[rstest]
#[case::no_database(WriteRequest::default(), Code::InvalidArgument)]
#[case::malformed_database(
    WriteRequest { database: "nonsense".into(), ..Default::default() },
    Code::InvalidArgument
)]
#[case::writes_before_the_handshake(
    WriteRequest {
        writes: WriteBatchSpec::new().put("c/a", fields!({ "v": 1i64 })).into_writes(),
        ..handshake()
    },
    Code::InvalidArgument
)]
#[case::resume(
    WriteRequest { stream_id: "1".into(), stream_token: vec![1], ..handshake() },
    Code::Unimplemented
)]
#[case::labels(
    WriteRequest { labels: HashMap::from([("a".into(), "b".into())]), ..handshake() },
    Code::Unimplemented
)]
#[tokio::test]
async fn invalid_first_requests_end_the_stream(#[case] first: WriteRequest, #[case] code: Code) {
    let mut db = TestEnv::new().build_db();
    assert_status_code(
        WriteHandle::open(&mut db, first).await.map(|(_, res)| res),
        code,
    );
    assert_status_code(db.get("c/a").await, Code::NotFound);
}

#[tokio::test]
async fn write_to_another_database_is_rejected() {
    let mut db = TestEnv::new().build_db();
    let (mut stream, _) = WriteHandle::open(&mut db, handshake()).await.unwrap();
    stream
        .send(WriteBatchSpec::new().put(
            "projects/other/databases/(default)/documents/c/a",
            fields!({ "v": 1i64 }),
        ))
        .await;
    assert_status_code(stream.next().await, Code::InvalidArgument);
}

#[tokio::test]
async fn open_stream_survives_clearing_the_database() {
    let mut db = TestEnv::new().build_db();
    let (mut stream, _) = WriteHandle::open(&mut db, handshake()).await.unwrap();
    db.clear_default_db().await;
    stream
        .send(WriteBatchSpec::new().put("c/a", fields!({ "v": 1i64 })))
        .await;
    stream.next().await.expect("write after clear");
    db.get("c/a").await.expect("written to the live database");
}

/// Transports other than gRPC call the handler directly.
#[tokio::test]
async fn handler_works_on_any_stream_and_forwards_transport_errors() {
    let db = TestEnv::new().build_db();
    let responses: Vec<_> = emulator_grpc::write_stream(
        db.project(),
        tokio_stream::iter([Ok(handshake()), Err(Status::cancelled("gone"))]),
    )
    .collect()
    .await;
    assert_eq!(responses.len(), 2);
    assert!(responses[0].is_ok());
    assert_eq!(responses[1].as_ref().unwrap_err().code(), Code::Cancelled);
}
