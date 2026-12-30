use std::sync::atomic::{AtomicU64, Ordering};

use emulator_database::{FirestoreProject, reference::RootRef};
use futures_util::{
    TryStreamExt,
    stream::{Stream, try_unfold},
};
use googleapis::google::firestore::v1::{WriteRequest, WriteResponse};
use tonic::{Result, Status};
use tracing::{Level, instrument};

static NEXT_STREAM_ID: AtomicU64 = AtomicU64::new(1);

/// Progress of one `Write` stream.
struct Session {
    root:      RootRef,
    /// Number of responses sent so far, used as the stream token.
    /// shortcut: tokens the client sends back are not checked, needed once streams can be resumed.
    responses: u64,
}

/// Handles one `Write` stream, independent of the transport: `WriteRequest`s in, `WriteResponse`s
/// out.
///
/// The first request only opens the stream. Each later request is one atomic commit, applied in
/// order. The first error ends the stream. A request is only read once the response to the previous
/// one has been taken, so a client that does not read its responses cannot make the server buffer
/// them.
pub fn write_stream<S>(
    project: &'static FirestoreProject,
    requests: S,
) -> impl Stream<Item = Result<WriteResponse>> + Send + 'static
where
    S: Stream<Item = Result<WriteRequest>> + Send + Unpin + 'static,
{
    try_unfold(
        (requests, None::<Session>),
        move |(mut requests, session)| async move {
            let Some(request) = requests.try_next().await? else {
                return Ok(None);
            };
            let (response, session) = match session {
                None => open(request)?,
                Some(session) => apply(project, session, request).await?,
            };
            Ok(Some((response, (requests, Some(session)))))
        },
    )
}

fn open(request: WriteRequest) -> Result<(WriteResponse, Session)> {
    let WriteRequest {
        database,
        stream_id,
        writes,
        stream_token,
        labels,
        request_options,
    } = request;
    unimplemented_collection!(labels);
    unimplemented_option!(request_options);
    if !stream_id.is_empty() || !stream_token.is_empty() {
        unimplemented!("resuming a write stream");
    }
    if !writes.is_empty() {
        return Err(Status::invalid_argument(
            "writes must be empty on the first request of a write stream",
        ));
    }

    let session = Session {
        root:      database.parse()?,
        responses: 1,
    };
    let response = WriteResponse {
        stream_id:     NEXT_STREAM_ID.fetch_add(1, Ordering::Relaxed).to_string(),
        stream_token:  session.token(),
        write_results: vec![],
        commit_time:   None,
    };
    Ok((response, session))
}

#[instrument(level = Level::DEBUG, skip_all, fields(count = request.writes.len()), err(level = Level::DEBUG))]
async fn apply(
    project: &'static FirestoreProject,
    mut session: Session,
    request: WriteRequest,
) -> Result<(WriteResponse, Session)> {
    unimplemented_collection!(request.labels);
    unimplemented_option!(request.request_options);

    // Looked up again for every request: clearing or importing replaces the database, while clients
    // keep their stream open.
    let database = project.database(&session.root).await;
    let (commit_time, write_results) = database.commit(request.writes, None).await?;

    session.responses += 1;
    let response = WriteResponse {
        stream_id: String::new(),
        stream_token: session.token(),
        write_results,
        commit_time: Some(commit_time),
    };
    Ok((response, session))
}

impl Session {
    fn token(&self) -> Vec<u8> {
        self.responses.to_be_bytes().to_vec()
    }
}
