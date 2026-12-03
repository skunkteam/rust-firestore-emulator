#![allow(unused_crate_dependencies)]

use std::time::Duration;

use axum::{
    Router,
    body::{Body, BodyDataStream, Bytes, to_bytes},
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header},
};
use emulator_database::{
    FirestoreProject,
    config::FirestoreConfig,
    snapshot::{EOF_MAGIC, FORMAT_MAJOR, MAX_FRAME_BYTES, SNAPSHOT_MAGIC},
};
use emulator_http::RouterBuilder;
use googletest::prelude::*;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::json;
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tower::ServiceExt;

#[derive(Clone)]
struct Client {
    router: Router,
}

impl Client {
    fn request(&self, method: Method, uri: impl Into<String>) -> TestRequestBuilder {
        TestRequestBuilder {
            router: self.router.clone(),
            method,
            uri: uri.into(),
            headers: HeaderMap::new(),
            body: Body::empty(),
        }
    }

    fn get(&self, uri: impl Into<String>) -> TestRequestBuilder {
        self.request(Method::GET, uri)
    }

    fn post(&self, uri: impl Into<String>) -> TestRequestBuilder {
        self.request(Method::POST, uri)
    }

    fn patch(&self, uri: impl Into<String>) -> TestRequestBuilder {
        self.request(Method::PATCH, uri)
    }

    fn delete(&self, uri: impl Into<String>) -> TestRequestBuilder {
        self.request(Method::DELETE, uri)
    }
}

struct TestRequestBuilder {
    router:  Router,
    method:  Method,
    uri:     String,
    headers: HeaderMap,
    body:    Body,
}

impl TestRequestBuilder {
    fn header(mut self, name: header::HeaderName, value: HeaderValue) -> Self {
        self.headers.insert(name, value);
        self
    }

    fn append_header(mut self, name: header::HeaderName, value: HeaderValue) -> Self {
        self.headers.append(name, value);
        self
    }

    fn json<T: Serialize + ?Sized>(mut self, value: &T) -> Self {
        self.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        self.body = Body::from(serde_json::to_vec(value).expect("serialize JSON request body"));
        self
    }

    fn octet_stream(mut self, body: impl Into<Bytes>) -> Self {
        self.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        );
        self.body = Body::from(body.into());
        self
    }

    fn bytes_body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = Body::from(body.into());
        self
    }

    fn stream<S, D, E>(mut self, stream: S) -> Self
    where
        S: Stream<Item = std::result::Result<D, E>> + Send + 'static,
        D: Into<Bytes> + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
    {
        self.body = Body::from_stream(stream);
        self
    }

    async fn send(self) -> Result<TestResponse> {
        let mut request = Request::builder()
            .method(self.method)
            .uri(self.uri)
            .body(self.body)?;
        *request.headers_mut() = self.headers;
        let resp = self.router.oneshot(request).await?;
        let status = resp.status();
        let headers = resp.headers().clone();
        Ok(TestResponse {
            status,
            headers,
            body: Some(resp.into_body()),
            stream: None,
        })
    }
}

struct TestResponse {
    status:  StatusCode,
    headers: HeaderMap,
    body:    Option<Body>,
    stream:  Option<BodyDataStream>,
}

impl TestResponse {
    fn status(&self) -> StatusCode {
        self.status
    }

    fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    async fn bytes(mut self) -> Result<Bytes> {
        let body = self.body.take().expect("response body already consumed");
        Ok(to_bytes(body, usize::MAX).await?)
    }

    async fn text(self) -> Result<String> {
        Ok(String::from_utf8(self.bytes().await?.to_vec())?)
    }

    async fn json<T: DeserializeOwned>(self) -> Result<T> {
        Ok(serde_json::from_slice(&self.bytes().await?)?)
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>> {
        if self.stream.is_none() {
            let body = self.body.take().expect("response body already consumed");
            self.stream = Some(body.into_data_stream());
        }
        Ok(self.stream.as_mut().unwrap().next().await.transpose()?)
    }
}

async fn spawn_server(
    default_enterprise: bool,
) -> Result<(&'static FirestoreProject, Client, String)> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig {
        default_enterprise,
        ..Default::default()
    })));
    let router = RouterBuilder::new(project).build();
    Ok((project, Client { router }, String::new()))
}

#[gtest]
#[tokio::test]
async fn test_database_admin_api() -> Result<()> {
    let (_project, client, base_url) = spawn_server(false).await?;
    let url = format!("{base_url}/v1/projects/my-project/databases/(default)");

    // 1. GET - Should default to STANDARD (because default_enterprise is false)
    let res = client.get(&url).send().await?;
    expect_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await?;
    expect_eq!(body["name"], "projects/my-project/databases/(default)");
    expect_eq!(body["databaseEdition"], "STANDARD");
    expect_eq!(body["concurrencyMode"], "PESSIMISTIC");

    // 2. PATCH - Change to ENTERPRISE
    let res = client
        .patch(&url)
        .json(&json!({
            "databaseEdition": "ENTERPRISE"
        }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await?;
    expect_eq!(body["name"], "projects/my-project/databases/(default)");
    expect_eq!(body["databaseEdition"], "ENTERPRISE");
    expect_eq!(body["concurrencyMode"], "OPTIMISTIC");

    // 3. GET - Should now be ENTERPRISE and OPTIMISTIC
    let res = client.get(&url).send().await?;
    expect_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await?;
    expect_eq!(body["databaseEdition"], "ENTERPRISE");
    expect_eq!(body["concurrencyMode"], "OPTIMISTIC");

    // 4. PATCH - Change to PESSIMISTIC
    let res = client
        .patch(&url)
        .json(&json!({
            "concurrencyMode": "PESSIMISTIC"
        }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await?;
    expect_eq!(body["databaseEdition"], "ENTERPRISE");
    expect_eq!(body["concurrencyMode"], "PESSIMISTIC");

    // 5. GET - Should now be ENTERPRISE and PESSIMISTIC
    let res = client.get(&url).send().await?;
    expect_eq!(res.status(), StatusCode::OK);
    let body: serde_json::Value = res.json().await?;
    expect_eq!(body["databaseEdition"], "ENTERPRISE");
    expect_eq!(body["concurrencyMode"], "PESSIMISTIC");

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_firestore_v1_rest_crud_and_types() -> Result<()> {
    let (_project, client, base_url) = spawn_server(false).await?;
    let docs_root = format!("{base_url}/v1/projects/p/databases/(default)/documents");

    // 1. Create document with all 11 storable Firestore value types
    let create_res = client
        .post(format!("{docs_root}/metrics?documentId=m1"))
        .json(&json!({
            "fields": {
                "nullField": { "nullValue": null },
                "boolField": { "booleanValue": true },
                "maxInt": { "integerValue": "9223372036854775807" },
                "minInt": { "integerValue": "-9223372036854775808" },
                "oneInt": { "integerValue": "1" },
                "oneFloat": { "doubleValue": 1.0 },
                "nanFloat": { "doubleValue": "NaN" },
                "infFloat": { "doubleValue": "Infinity" },
                "negInfFloat": { "doubleValue": "-Infinity" },
                "tsField": { "timestampValue": "2026-11-10T15:30:45.123456789Z" },
                "strField": { "stringValue": "hello" },
                "bytesField": { "bytesValue": "AAECAw==" },
                "refField": { "referenceValue": "projects/p/databases/(default)/documents/users/alice" },
                "geoField": { "geoPointValue": { "latitude": 52.3676, "longitude": 4.9041 } },
                "arrField": {
                    "arrayValue": {
                        "values": [
                            { "integerValue": "42" },
                            { "doubleValue": 42.0 }
                        ]
                    }
                },
                "mapField": {
                    "mapValue": {
                        "fields": {
                            "nested": { "stringValue": "value" }
                        }
                    }
                }
            }
        }))
        .send()
        .await?;
    expect_eq!(create_res.status(), StatusCode::OK);
    let created: serde_json::Value = create_res.json().await?;
    expect_eq!(
        created["name"],
        "projects/p/databases/(default)/documents/metrics/m1"
    );
    expect_eq!(
        created["fields"]["maxInt"]["integerValue"],
        "9223372036854775807"
    );
    expect_eq!(
        created["fields"]["minInt"]["integerValue"],
        "-9223372036854775808"
    );
    expect_eq!(created["fields"]["oneInt"]["integerValue"], "1");
    expect_eq!(created["fields"]["oneFloat"]["doubleValue"], 1.0);
    expect_eq!(created["fields"]["nanFloat"]["doubleValue"], "NaN");
    expect_eq!(created["fields"]["infFloat"]["doubleValue"], "Infinity");
    expect_eq!(created["fields"]["negInfFloat"]["doubleValue"], "-Infinity");
    expect_eq!(created["fields"]["bytesField"]["bytesValue"], "AAECAw==");
    let initial_update_time = created["updateTime"].as_str().unwrap().to_string();

    // 2. GetDocument with mask.fieldPaths
    let get_res = client
        .get(format!(
            "{docs_root}/metrics/m1?mask.fieldPaths=maxInt&mask.fieldPaths=oneFloat"
        ))
        .send()
        .await?;
    expect_eq!(get_res.status(), StatusCode::OK);
    let masked: serde_json::Value = get_res.json().await?;
    expect_eq!(
        masked["fields"]["maxInt"]["integerValue"],
        "9223372036854775807"
    );
    expect_eq!(masked["fields"]["oneFloat"]["doubleValue"], 1.0);
    expect_that!(masked["fields"].get("strField"), none());

    // 3. UpdateDocument with updateMask.fieldPaths and URL-encoded currentDocument.updateTime
    let encoded_ts = initial_update_time.replace(':', "%3A");
    let patch_res = client
        .patch(format!(
            "{docs_root}/metrics/m1?updateMask.fieldPaths=strField&updateMask.\
             fieldPaths=nullField&currentDocument.updateTime={encoded_ts}"
        ))
        .json(&json!({
            "fields": {
                "strField": { "stringValue": "updated" }
            }
        }))
        .send()
        .await?;
    expect_eq!(patch_res.status(), StatusCode::OK);
    let patched: serde_json::Value = patch_res.json().await?;
    expect_eq!(patched["fields"]["strField"]["stringValue"], "updated");
    // nullField was in updateMask but omitted from fields, so it must be deleted
    expect_that!(patched["fields"].get("nullField"), none());
    // maxInt was NOT in updateMask, so it must be preserved intact
    expect_eq!(
        patched["fields"]["maxInt"]["integerValue"],
        "9223372036854775807"
    );

    // 4. Phantom ancestor document discovery via subcollection + ListDocuments?showMissing=true
    let sub_create = client
        .post(format!(
            "{docs_root}/rooms/room-phantom/messages?documentId=msg-1"
        ))
        .json(&json!({
            "fields": { "text": { "stringValue": "hi" } }
        }))
        .send()
        .await?;
    expect_eq!(sub_create.status(), StatusCode::OK);

    // Root :listCollectionIds should list metrics and rooms
    let root_cols_res = client
        .post(format!("{docs_root}:listCollectionIds"))
        .json(&json!({}))
        .send()
        .await?;
    expect_eq!(root_cols_res.status(), StatusCode::OK);
    let root_cols: serde_json::Value = root_cols_res.json().await?;
    expect_eq!(root_cols["collectionIds"], json!(["metrics", "rooms"]));

    // ListDocuments on rooms WITH showMissing=true
    let list_rooms_res = client
        .get(format!(
            "{docs_root}/rooms?showMissing=true&mask.fieldPaths=__name__"
        ))
        .send()
        .await?;
    expect_eq!(list_rooms_res.status(), StatusCode::OK);
    let rooms_body: serde_json::Value = list_rooms_res.json().await?;
    expect_eq!(rooms_body["documents"].as_array().unwrap().len(), 1);
    expect_eq!(
        rooms_body["documents"][0]["name"],
        "projects/p/databases/(default)/documents/rooms/room-phantom"
    );
    expect_that!(rooms_body["documents"][0].get("createTime"), none());
    expect_that!(rooms_body["documents"][0].get("updateTime"), none());

    // Subcollection :listCollectionIds on phantom document rooms/room-phantom
    let sub_cols_res = client
        .post(format!("{docs_root}/rooms/room-phantom:listCollectionIds"))
        .json(&json!({}))
        .send()
        .await?;
    expect_eq!(sub_cols_res.status(), StatusCode::OK);
    let sub_cols: serde_json::Value = sub_cols_res.json().await?;
    expect_eq!(sub_cols["collectionIds"], json!(["messages"]));

    // Delete subcollection document msg-1 via REST DeleteDocument; phantom room-phantom must
    // disappear!
    let del_res = client
        .delete(format!("{docs_root}/rooms/room-phantom/messages/msg-1"))
        .send()
        .await?;
    expect_eq!(del_res.status(), StatusCode::OK);

    let list_rooms_after = client
        .get(format!("{docs_root}/rooms?showMissing=true"))
        .send()
        .await?;
    expect_eq!(list_rooms_after.status(), StatusCode::OK);
    let rooms_after_body: serde_json::Value = list_rooms_after.json().await?;
    expect_eq!(
        rooms_after_body
            .get("documents")
            .and_then(|d| d.as_array())
            .map_or(0, Vec::len),
        0
    );

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_firestore_v1_rest_run_query() -> Result<()> {
    let (_project, client, base_url) = spawn_server(false).await?;
    let docs_root = format!("{base_url}/v1/projects/p/databases/(default)/documents");

    for (id, age, active) in [("alice", 30, true), ("bob", 19, true), ("carol", 42, false)] {
        let res = client
            .post(format!("{docs_root}/users?documentId={id}"))
            .json(&json!({
                "fields": {
                    "age": { "integerValue": age.to_string() },
                    "active": { "booleanValue": active }
                }
            }))
            .send()
            .await?;
        expect_eq!(res.status(), StatusCode::OK);
    }

    // Query matching active == true AND age >= 21 ordered by age DESC
    let query_res = client
        .post(format!("{docs_root}:runQuery"))
        .json(&json!({
            "structuredQuery": {
                "from": [{ "collectionId": "users" }],
                "where": {
                    "compositeFilter": {
                        "op": "AND",
                        "filters": [
                            {
                                "fieldFilter": {
                                    "field": { "fieldPath": "active" },
                                    "op": "EQUAL",
                                    "value": { "booleanValue": true }
                                }
                            },
                            {
                                "fieldFilter": {
                                    "field": { "fieldPath": "age" },
                                    "op": "GREATER_THAN_OR_EQUAL",
                                    "value": { "integerValue": "21" }
                                }
                            }
                        ]
                    }
                },
                "orderBy": [
                    { "field": { "fieldPath": "age" }, "direction": "DESCENDING" }
                ],
                "limit": 10
            }
        }))
        .send()
        .await?;
    expect_eq!(query_res.status(), StatusCode::OK);
    let rows: Vec<serde_json::Value> = query_res.json().await?;
    expect_eq!(rows.len(), 1);
    expect_eq!(
        rows[0]["document"]["name"],
        "projects/p/databases/(default)/documents/users/alice"
    );
    expect_that!(rows[0].get("readTime"), some(anything()));

    // Empty result query returns single RunQueryResponse with readTime and no document
    let empty_res = client
        .post(format!("{docs_root}:runQuery"))
        .json(&json!({
            "structuredQuery": {
                "from": [{ "collectionId": "users" }],
                "where": {
                    "fieldFilter": {
                        "field": { "fieldPath": "age" },
                        "op": "GREATER_THAN",
                        "value": { "integerValue": "100" }
                    }
                }
            }
        }))
        .send()
        .await?;
    expect_eq!(empty_res.status(), StatusCode::OK);
    let empty_rows: Vec<serde_json::Value> = empty_res.json().await?;
    expect_eq!(empty_rows.len(), 1);
    expect_that!(empty_rows[0].get("document"), none());
    expect_that!(empty_rows[0].get("readTime"), some(anything()));

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_rest_error_envelopes_and_404_isolation() -> Result<()> {
    let (_project, client, base_url) = spawn_server(false).await?;
    let docs_root = format!("{base_url}/v1/projects/p/databases/(default)/documents");

    // 1. Invalid documentId on CreateDocument -> 400 INVALID_ARGUMENT; omitted/empty documentId
    //    assigns a unique 20-char [A-Za-z0-9] auto-ID.
    let bad_id = client
        .post(format!("{docs_root}/users?documentId=__reserved__"))
        .json(&json!({ "fields": {} }))
        .send()
        .await?;
    expect_eq!(bad_id.status(), StatusCode::BAD_REQUEST);
    let err: serde_json::Value = bad_id.json().await?;
    expect_eq!(err["error"]["code"], 400);
    expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");

    let auto_omitted = client
        .post(format!("{docs_root}/users"))
        .json(&json!({ "fields": { "src": { "stringValue": "omitted" } } }))
        .send()
        .await?;
    expect_eq!(auto_omitted.status(), StatusCode::OK);
    let auto_omitted_json: serde_json::Value = auto_omitted.json().await?;
    let auto_omitted_name = auto_omitted_json["name"].as_str().unwrap();
    let auto_omitted_id = auto_omitted_name
        .strip_prefix("projects/p/databases/(default)/documents/users/")
        .unwrap();
    expect_eq!(auto_omitted_id.len(), 20);
    expect_true!(auto_omitted_id.bytes().all(|b| b.is_ascii_alphanumeric()));

    let auto_empty = client
        .post(format!("{docs_root}/users?documentId="))
        .json(&json!({}))
        .send()
        .await?;
    expect_eq!(auto_empty.status(), StatusCode::OK);
    let auto_empty_json: serde_json::Value = auto_empty.json().await?;
    let auto_empty_name = auto_empty_json["name"].as_str().unwrap();
    let auto_empty_id = auto_empty_name
        .strip_prefix("projects/p/databases/(default)/documents/users/")
        .unwrap();
    expect_eq!(auto_empty_id.len(), 20);
    expect_true!(auto_empty_id.bytes().all(|b| b.is_ascii_alphanumeric()));
    expect_ne!(auto_empty_id, auto_omitted_id);

    let fetched_omitted = client
        .get(format!("{base_url}/v1/{auto_omitted_name}"))
        .send()
        .await?;
    expect_eq!(fetched_omitted.status(), StatusCode::OK);
    let fetched_omitted_json: serde_json::Value = fetched_omitted.json().await?;
    expect_eq!(
        fetched_omitted_json["fields"]["src"]["stringValue"],
        "omitted"
    );

    let unknown_field = client
        .post(format!("{docs_root}/users"))
        .json(&json!({ "structuredQuery": {} }))
        .send()
        .await?;
    expect_eq!(unknown_field.status(), StatusCode::BAD_REQUEST);
    let unknown_err: serde_json::Value = unknown_field.json().await?;
    expect_eq!(unknown_err["error"]["code"], 400);
    expect_eq!(unknown_err["error"]["status"], "INVALID_ARGUMENT");

    // 2. Duplicate CreateDocument -> 409 ALREADY_EXISTS
    client
        .post(format!("{docs_root}/users?documentId=dup"))
        .json(&json!({ "fields": {} }))
        .send()
        .await?;
    let dup = client
        .post(format!("{docs_root}/users?documentId=dup"))
        .json(&json!({ "fields": {} }))
        .send()
        .await?;
    expect_eq!(dup.status(), StatusCode::CONFLICT);
    let dup_err: serde_json::Value = dup.json().await?;
    expect_eq!(dup_err["error"]["code"], 409);
    expect_eq!(dup_err["error"]["status"], "ALREADY_EXISTS");

    // 3. Empty {} Value object -> 400 INVALID_ARGUMENT
    let empty_val = client
        .post(format!("{docs_root}/users?documentId=bad"))
        .json(&json!({ "fields": { "broken": {} } }))
        .send()
        .await?;
    expect_eq!(empty_val.status(), StatusCode::BAD_REQUEST);
    let empty_err: serde_json::Value = empty_val.json().await?;
    expect_eq!(empty_err["error"]["status"], "INVALID_ARGUMENT");

    // 4. Preconditions on PATCH: Exists(true) on missing -> 404 NOT_FOUND; UpdateTime mismatch ->
    //    400 FAILED_PRECONDITION
    let missing_exists = client
        .patch(format!(
            "{docs_root}/users/missing-doc?currentDocument.exists=true"
        ))
        .json(&json!({ "fields": {} }))
        .send()
        .await?;
    expect_eq!(missing_exists.status(), StatusCode::NOT_FOUND);
    let missing_exists_err: serde_json::Value = missing_exists.json().await?;
    expect_eq!(missing_exists_err["error"]["code"], 404);
    expect_eq!(missing_exists_err["error"]["status"], "NOT_FOUND");

    let precond = client
        .patch(format!(
            "{docs_root}/users/missing-doc?currentDocument.updateTime=1970-01-01T00:00:01Z"
        ))
        .json(&json!({ "fields": {} }))
        .send()
        .await?;
    expect_eq!(precond.status(), StatusCode::BAD_REQUEST);
    let precond_err: serde_json::Value = precond.json().await?;
    expect_eq!(precond_err["error"]["code"], 400);
    expect_eq!(precond_err["error"]["status"], "FAILED_PRECONDITION");

    // 5. Unmatched /v1/... and /emulator/v1/... routes return 404 JSON, never 200 HTML
    let unknown_v1 = client
        .get(format!("{base_url}/v1/unknown/path"))
        .send()
        .await?;
    expect_eq!(unknown_v1.status(), StatusCode::NOT_FOUND);
    let v1_err: serde_json::Value = unknown_v1.json().await?;
    expect_eq!(v1_err["error"]["status"], "NOT_FOUND");

    let unknown_em = client
        .get(format!("{base_url}/emulator/v1/nonexistent"))
        .send()
        .await?;
    expect_eq!(unknown_em.status(), StatusCode::NOT_FOUND);

    #[cfg(feature = "ui")]
    {
        let missing_asset = client
            .get(format!("{base_url}/ui/nonexistent.js"))
            .send()
            .await?;
        expect_eq!(missing_asset.status(), StatusCode::NOT_FOUND);

        let dts_asset = client
            .get(format!("{base_url}/ui/lit-html.d.ts"))
            .send()
            .await?;
        expect_eq!(dts_asset.status(), StatusCode::NOT_FOUND);

        let md_asset = client
            .get(format!("{base_url}/ui/README.md"))
            .send()
            .await?;
        expect_eq!(md_asset.status(), StatusCode::NOT_FOUND);

        for blocked_test_asset in [
            "/ui/tests/a11y-and-modals.test.mjs",
            "/ui/tests/foo.js",
            "/ui/Tests/foo.js",
            "/ui/TESTS/foo.js",
        ] {
            let test_asset = client
                .get(format!("{base_url}{blocked_test_asset}"))
                .send()
                .await?;
            expect_eq!(test_asset.status(), StatusCode::NOT_FOUND);
        }

        let root_html = client.get(format!("{base_url}/")).send().await?;
        expect_eq!(root_html.status(), StatusCode::OK);
        expect_eq!(
            root_html
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8")
        );
        let html_body = root_html.text().await?;
        expect_that!(html_body, contains_substring("window.EMULATOR_VERSION="));
        expect_that!(html_body, contains_substring("/ui/app.js"));

        let spa_deep = client
            .get(format!(
                "{base_url}/projects/demo/databases/(default)/documents/users/alice"
            ))
            .send()
            .await?;
        expect_eq!(spa_deep.status(), StatusCode::OK);

        for js_path in [
            "/ui/app.js",
            "/ui/state.js",
            "/ui/router.js",
            "/ui/values.js",
            "/ui/api.js",
            "/ui/components/combobox.js",
            "/ui/components/contention.js",
            "/ui/components/editor.js",
            "/ui/components/explorer.js",
            "/ui/components/modals.js",
            "/ui/components/query-model.js",
            "/ui/components/query-suggestions.js",
            "/ui/components/query.js",
            "/ui/lit-html.js",
            "/lit-html.js",
        ] {
            let res = client.get(format!("{base_url}{js_path}")).send().await?;
            expect_eq!(res.status(), StatusCode::OK);
            expect_eq!(
                res.headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok()),
                Some("text/javascript; charset=utf-8")
            );
        }

        let css_res = client
            .get(format!("{base_url}/ui/styles.css"))
            .send()
            .await?;
        expect_eq!(css_res.status(), StatusCode::OK);
        expect_eq!(
            css_res
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("text/css; charset=utf-8")
        );
    }

    #[cfg(not(feature = "ui"))]
    {
        let root_ok = client.get(format!("{base_url}/")).send().await?;
        expect_eq!(root_ok.status(), StatusCode::OK);
        expect_eq!(root_ok.text().await?, "OK");

        let meta_res = client.get(format!("{base_url}/emulator/v1")).send().await?;
        expect_eq!(meta_res.status(), StatusCode::OK);
        let dbs: Vec<String> = meta_res.json().await?;
        expect_that!(
            dbs,
            contains(eq("projects/p/databases/(default)/documents"))
        );
    }

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_sse_events_stream() -> Result<()> {
    let (_project, client, base_url) = spawn_server(false).await?;

    let mut sse_res = client
        .get(format!("{base_url}/emulator/v1/events"))
        .send()
        .await?;
    expect_eq!(sse_res.status(), StatusCode::OK);

    // Trigger database_created + documents_changed + database_cleared
    let docs_root = format!("{base_url}/v1/projects/sse-proj/databases/(default)/documents");
    let create_res = client
        .post(format!("{docs_root}/items?documentId=item1"))
        .json(&json!({ "fields": { "n": { "integerValue": "1" } } }))
        .send()
        .await?;
    expect_eq!(create_res.status(), StatusCode::OK);

    let clear_res = client
        .delete(format!(
            "{base_url}/emulator/v1/projects/sse-proj/databases/(default)/documents"
        ))
        .send()
        .await?;
    expect_eq!(clear_res.status(), StatusCode::OK);

    let mut collected = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if collected.contains("\"database_created\"")
            && collected.contains("\"documents_changed\"")
            && collected.contains("\"database_cleared\"")
        {
            break;
        }
        if let Ok(chunk_res) =
            tokio::time::timeout(Duration::from_millis(500), sse_res.chunk()).await
            && let Some(bytes) = chunk_res?
        {
            collected.push_str(&String::from_utf8_lossy(&bytes));
        }
    }

    expect_that!(collected, contains_substring("\"database_created\""));
    expect_that!(collected, contains_substring("\"documents_changed\""));
    expect_that!(collected, contains_substring("\"database_cleared\""));

    let created_pos = collected.find("\"database_created\"").unwrap();
    let changed_pos = collected.find("\"documents_changed\"").unwrap();
    let cleared_pos = collected.find("\"database_cleared\"").unwrap();
    expect_pred!(created_pos < changed_pos);
    expect_pred!(changed_pos < cleared_pos);

    Ok(())
}

#[gtest]
#[tokio::test(start_paused = true)]
async fn test_sse_heartbeat_and_malformed_json_rejection() -> Result<()> {
    // Drive the Axum router directly in-memory (`oneshot` + `BodyDataStream`) rather than over an
    // OS loopback TCP socket so `start_paused = true` virtual-time auto-advance never races Linux
    // kernel Nagle / Delayed-ACK timers.
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();

    // 1. Malformed JSON payloads are rejected with 4xx client errors on both Admin and REST
    //    endpoints.
    let bad_admin = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri("/v1/projects/p/databases/(default)")
                .header("content-type", "application/json")
                .body(Body::from("{malformed-json"))?,
        )
        .await?;
    expect_pred!(bad_admin.status().is_client_error());

    let bad_rest = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/v1/projects/p/databases/(default)/documents/items?documentId=i1")
                .header("content-type", "application/json")
                .body(Body::from("{\"fields\": "))?,
        )
        .await?;
    expect_pred!(bad_rest.status().is_client_error());

    // 2. Under `start_paused = true`, advancing across the 15-second SSE KeepAlive interval emits a
    //    `: heartbeat` comment frame without waiting 15 seconds of wall-clock time.
    let sse_res = router
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/emulator/v1/events")
                .body(Body::empty())?,
        )
        .await?;
    expect_eq!(sse_res.status(), StatusCode::OK);

    let mut sse_stream = sse_res.into_body().into_data_stream();
    let before_interval = tokio::time::timeout(Duration::from_secs(14), sse_stream.next()).await;
    expect_pred!(before_interval.is_err());

    let chunk = tokio::time::timeout(Duration::from_secs(2), sse_stream.next())
        .await
        .expect("SSE keep-alive heartbeat should fire at 15s virtual time")
        .expect("SSE stream should remain open and yield heartbeat bytes")?;
    let text = String::from_utf8_lossy(&chunk);
    expect_that!(text.as_ref(), contains_substring(": heartbeat"));

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_rest_vector_passthrough_body_limit_and_run_query_find_nearest() -> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();
    let docs_root = "/v1/projects/p/databases/(default)/documents";

    // 1. POST :runQuery with object `findNearest` returns 501 UNIMPLEMENTED; non-object returns
    //    400.
    let unimpl_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("{docs_root}:runQuery"))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&json!({
                    "structuredQuery": {
                        "from": [{ "collectionId": "items" }],
                        "findNearest": {
                            "vectorField": { "fieldPath": "embedding" },
                            "distanceMeasure": "EUCLIDEAN",
                            "queryVector": {
                                "mapValue": {
                                    "fields": {
                                        "__type__": { "stringValue": "__vector__" },
                                        "value": {
                                            "arrayValue": {
                                                "values": [{ "doubleValue": 1.0 }]
                                            }
                                        }
                                    }
                                }
                            },
                            "limit": 1
                        }
                    }
                }))?))?,
        )
        .await?;
    expect_eq!(unimpl_res.status(), StatusCode::NOT_IMPLEMENTED);
    let unimpl_bytes = to_bytes(unimpl_res.into_body(), usize::MAX).await?;
    let unimpl_body: serde_json::Value = serde_json::from_slice(&unimpl_bytes)?;
    expect_eq!(unimpl_body["error"]["status"], "UNIMPLEMENTED");

    let bad_fn_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("{docs_root}:runQuery"))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&json!({
                    "structuredQuery": {
                        "from": [{ "collectionId": "items" }],
                        "findNearest": 123
                    }
                }))?))?,
        )
        .await?;
    expect_eq!(bad_fn_res.status(), StatusCode::BAD_REQUEST);
    let bad_fn_bytes = to_bytes(bad_fn_res.into_body(), usize::MAX).await?;
    let bad_fn_body: serde_json::Value = serde_json::from_slice(&bad_fn_bytes)?;
    expect_eq!(bad_fn_body["error"]["status"], "INVALID_ARGUMENT");

    // 2. PATCH and GET with a valid __vector__ map (including -0.0) serialize "__type__" before
    //    "value" deterministically and preserve -0.0; invalid __vector__ writes return 400.
    let vec_payload = json!({
        "fields": {
            "embedding": {
                "mapValue": {
                    "fields": {
                        "value": {
                            "arrayValue": {
                                "values": [
                                    { "doubleValue": -0.0 },
                                    { "doubleValue": 2.5 }
                                ]
                            }
                        },
                        "__type__": { "stringValue": "__vector__" }
                    }
                }
            }
        }
    });
    let patch_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("{docs_root}/items/v1"))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&vec_payload)?))?,
        )
        .await?;
    expect_eq!(patch_res.status(), StatusCode::OK);
    let patch_bytes = to_bytes(patch_res.into_body(), usize::MAX).await?;
    let patch_text = String::from_utf8(patch_bytes.to_vec())?;
    let type_pos = patch_text
        .find("\"__type__\"")
        .expect("PATCH response should contain __type__");
    let value_pos = patch_text
        .find("\"value\"")
        .expect("PATCH response should contain value");
    expect_pred!(type_pos < value_pos);
    expect_that!(patch_text.as_str(), contains_substring("-0.0"));

    let get_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("{docs_root}/items/v1"))
                .body(Body::empty())?,
        )
        .await?;
    expect_eq!(get_res.status(), StatusCode::OK);
    let get_bytes = to_bytes(get_res.into_body(), usize::MAX).await?;
    let get_text = String::from_utf8(get_bytes.to_vec())?;
    let get_type_pos = get_text
        .find("\"__type__\"")
        .expect("GET response should contain __type__");
    let get_value_pos = get_text
        .find("\"value\"")
        .expect("GET response should contain value");
    expect_pred!(get_type_pos < get_value_pos);
    expect_that!(get_text.as_str(), contains_substring("-0.0"));

    let invalid_vec_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("{docs_root}/items/bad"))
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&json!({
                    "fields": {
                        "embedding": {
                            "mapValue": {
                                "fields": {
                                    "__type__": { "stringValue": "__vector__" },
                                    "value": { "arrayValue": { "values": [] } }
                                }
                            }
                        }
                    }
                }))?))?,
        )
        .await?;
    expect_eq!(invalid_vec_res.status(), StatusCode::BAD_REQUEST);
    let invalid_vec_bytes = to_bytes(invalid_vec_res.into_body(), usize::MAX).await?;
    let invalid_vec_body: serde_json::Value = serde_json::from_slice(&invalid_vec_bytes)?;
    expect_eq!(invalid_vec_body["error"]["status"], "INVALID_ARGUMENT");

    // 3. PATCH with a valid > 2 MiB multi-vector payload succeeds (200 OK) under the 50 MiB limit.
    let vector_2048 = json!({
        "mapValue": {
            "fields": {
                "__type__": { "stringValue": "__vector__" },
                "value": {
                    "arrayValue": {
                        "values": vec![json!({ "doubleValue": 0.25 }); 2048]
                    }
                }
            }
        }
    });
    let mut big_fields = serde_json::Map::new();
    for i in 0..75 {
        big_fields.insert(format!("v{i}"), vector_2048.clone());
    }
    let big_body = serde_json::to_vec(&json!({ "fields": big_fields }))?;
    expect_pred!(big_body.len() > 2 * 1024 * 1024);

    let big_patch_res = router
        .oneshot(
            Request::builder()
                .method(Method::PATCH)
                .uri(format!("{docs_root}/items/big"))
                .header("content-type", "application/json")
                .body(Body::from(big_body))?,
        )
        .await?;
    expect_eq!(big_patch_res.status(), StatusCode::OK);

    Ok(())
}

async fn send_oneshot(
    router: &Router,
    method: Method,
    uri: &str,
    json_body: Option<serde_json::Value>,
) -> Result<(StatusCode, serde_json::Value)> {
    let mut builder = Request::builder().method(method).uri(uri);
    let body = if let Some(val) = json_body {
        builder = builder.header("content-type", "application/json");
        Body::from(serde_json::to_vec(&val)?)
    } else {
        Body::empty()
    };
    let resp = router.clone().oneshot(builder.body(body)?).await?;
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await?;
    let parsed = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes)?
    };
    Ok((status, parsed))
}

#[gtest]
#[tokio::test]
async fn test_rest_custom_verbs_percent_encoded_colons_and_empty_prefixes() -> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();
    let docs_root = "/v1/projects/p/databases/(default)/documents";

    // 1. Percent-encoded %3A in collection IDs must not be treated as a custom :verb.
    let (status, created_commit_col) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/events%3Acommit?documentId=d1"),
        Some(json!({ "fields": { "k": { "stringValue": "v1" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        created_commit_col["name"],
        "projects/p/databases/(default)/documents/events:commit/d1"
    );

    let (status, created_query_col) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/jobs%3ArunQuery?documentId=d1"),
        Some(json!({ "fields": { "k": { "stringValue": "v2" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        created_query_col["name"],
        "projects/p/databases/(default)/documents/jobs:runQuery/d1"
    );

    let (status, created_leading_colon) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/%3ArunQuery?documentId=d1"),
        Some(json!({ "fields": {} })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        created_leading_colon["name"],
        "projects/p/databases/(default)/documents/:runQuery/d1"
    );

    // 2. Empty prefix before :verb (`/:runQuery` or `/col/:runQuery`) must not route to root or
    //    produce trailing-slash Ref errors.
    let (status, empty_prefix_err) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/:runQuery"),
        Some(json!({
            "structuredQuery": { "from": [{ "collectionId": "events:commit" }] }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);
    expect_eq!(empty_prefix_err["error"]["status"], "INVALID_ARGUMENT");

    let (status, slash_prefix_err) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/col/:runQuery"),
        Some(json!({ "structuredQuery": {} })),
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    expect_eq!(slash_prefix_err["error"]["status"], "NOT_FOUND");

    // 3. Unencoded :runQuery on a document path with %3A inside the doc ID works as parent query.
    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/col/doc%3A1/sub?documentId=s1"),
        Some(json!({ "fields": { "ok": { "booleanValue": true } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);

    let (status, sub_rows) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/col/doc%3A1:runQuery"),
        Some(json!({
            "structuredQuery": { "from": [{ "collectionId": "sub" }] }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(sub_rows.as_array().unwrap().len(), 1);
    expect_eq!(
        sub_rows[0]["document"]["name"],
        "projects/p/databases/(default)/documents/col/doc:1/sub/s1"
    );

    // Percent-encoded database ID and document ID with :runAggregationQuery work, while
    // percent-encoded %3ArunAggregationQuery does not split as a custom verb.
    let (status, root_pct_agg) = send_oneshot(
        &router,
        Method::POST,
        "/v1/projects/p/databases/%28default%29/documents:runAggregationQuery",
        Some(json!({
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "events:commit" }] },
                "aggregations": [{ "count": {}, "alias": "c" }]
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        root_pct_agg[0]["result"]["aggregateFields"],
        json!({ "c": { "integerValue": "1" } })
    );

    let (status, doc_pct_agg) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/col/doc%3A1:runAggregationQuery"),
        Some(json!({
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "sub" }] },
                "aggregations": [{ "count": {}, "alias": "c" }]
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        doc_pct_agg[0]["result"]["aggregateFields"],
        json!({ "c": { "integerValue": "1" } })
    );

    let (status, encoded_verb_agg) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/col/doc%3ArunAggregationQuery"),
        Some(json!({
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "sub" }] },
                "aggregations": [{ "count": {}, "alias": "c" }]
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    expect_eq!(encoded_verb_agg["error"]["status"], "NOT_FOUND");

    // 4. Root-only Phase-2 verbs (:commit) return 501 only on valid database/documents:commit, and
    //    404 on subpaths or bogus paths; document-capable Phase-2 verbs return 501 on doc paths.
    let (status, root_commit) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}:commit"),
        Some(json!({})),
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_IMPLEMENTED);
    expect_eq!(root_commit["error"]["status"], "UNIMPLEMENTED");

    let (status, doc_commit) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/col/doc:commit"),
        Some(json!({})),
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    expect_eq!(doc_commit["error"]["status"], "NOT_FOUND");

    let (status, bogus_commit) =
        send_oneshot(&router, Method::POST, "/v1/projects/bogus:commit", None).await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    expect_eq!(bogus_commit["error"]["status"], "NOT_FOUND");

    let (status, doc_part) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/col/doc:partitionQuery"),
        Some(json!({})),
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_IMPLEMENTED);
    expect_eq!(doc_part["error"]["status"], "UNIMPLEMENTED");

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_rest_rejects_percent_encoded_slashes_and_preserves_plus() -> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();

    // Seed a real document so we verify %2F delete/read cannot target it.
    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        "/v1/projects/p/databases/(default)/documents/col/doc/sub?documentId=d1",
        Some(json!({ "fields": { "x": { "integerValue": "1" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);

    for (method, bad_uri) in [
        (
            Method::GET,
            "/v1/projects/p/databases/(default)%2Fdocuments",
        ),
        (Method::GET, "/v1/projects/p%2Fx/databases/(default)"),
        (Method::GET, "/v1/projects/p/databases/__reserved__"),
        (Method::GET, "/v1/projects/__reserved__/databases/(default)"),
        (Method::GET, "/v1/projects/p/databases/.."),
        (Method::GET, "/v1/projects/p/databases/%2E%2E"),
        (Method::GET, "/v1/projects/p/databases/%2E"),
        (
            Method::GET,
            "/v1/projects/p/databases/(default)%2Fdocuments%2Fcol%2Fdoc/documents/sub",
        ),
        (
            Method::GET,
            "/v1/projects/p/databases/(default)/documents/col/doc%2Fsub",
        ),
        (
            Method::PATCH,
            "/v1/projects/p/databases/(default)/documents/col/doc%2Fsub%2Fd1",
        ),
        (
            Method::DELETE,
            "/emulator/v1/projects/p/databases/(default)/documents/col/doc%2Fsub",
        ),
        (
            Method::DELETE,
            "/emulator/v1/projects/p/databases/(default)%2Fdocuments",
        ),
    ] {
        let body = (method == Method::PATCH).then(|| json!({ "fields": {} }));
        let (status, err) = send_oneshot(&router, method, bad_uri, body).await?;
        expect_eq!(status, StatusCode::BAD_REQUEST, "uri: {bad_uri}");
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT", "uri: {bad_uri}");
    }

    // Seeded doc must remain untouched after rejected %2F DELETE attempts.
    let (status, _) = send_oneshot(
        &router,
        Method::GET,
        "/v1/projects/p/databases/(default)/documents/col/doc/sub/d1",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);

    // Literal '+' in URL path segments must not be decoded as a space.
    let (status, created_plus) = send_oneshot(
        &router,
        Method::POST,
        "/v1/projects/p/databases/(default)/documents/col?documentId=doc%2B1",
        Some(json!({ "fields": { "plus": { "booleanValue": true } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        created_plus["name"],
        "projects/p/databases/(default)/documents/col/doc+1"
    );

    let (status, got_plus) = send_oneshot(
        &router,
        Method::GET,
        "/v1/projects/p/databases/(default)/documents/col/doc+1",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(got_plus["fields"]["plus"]["booleanValue"], true);

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_patch_database_coupling_sse_events_and_update_mask() -> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();
    let admin_url = "/v1/projects/p/databases/(default)";

    // Subscribe to in-memory SSE events before patching.
    let sse_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/emulator/v1/events")
                .body(Body::empty())?,
        )
        .await?;
    expect_eq!(sse_resp.status(), StatusCode::OK);
    let mut sse_stream = sse_resp.into_body().into_data_stream();

    // 1. Switching from STANDARD+PESSIMISTIC -> ENTERPRISE+PESSIMISTIC must not transiently flip
    //    optimistic_concurrency or emit duplicate database_config_changed events.
    let (status, patched) = send_oneshot(
        &router,
        Method::PATCH,
        admin_url,
        Some(json!({
            "databaseEdition": "ENTERPRISE",
            "concurrencyMode": "PESSIMISTIC"
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(patched["databaseEdition"], "ENTERPRISE");
    expect_eq!(patched["concurrencyMode"], "PESSIMISTIC");

    // Trigger one sentinel event afterward so we can deterministically read all preceding events.
    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        "/v1/projects/p/databases/(default)/documents/items?documentId=sentinel",
        Some(json!({ "fields": {} })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);

    let mut sse_text = String::new();
    while !sse_text.contains("\"documents_changed\"") {
        let chunk = tokio::time::timeout(Duration::from_secs(2), sse_stream.next())
            .await
            .expect("SSE chunk arrived")
            .expect("SSE stream open")?;
        sse_text.push_str(&String::from_utf8_lossy(&chunk));
    }
    expect_eq!(sse_text.matches("\"database_config_changed\"").count(), 1);

    // 2. updateMask restricts which fields in the PATCH body are applied.
    let (status, mask_concurrency) = send_oneshot(
        &router,
        Method::PATCH,
        &format!("{admin_url}?updateMask=concurrencyMode"),
        Some(json!({
            "databaseEdition": "STANDARD",
            "concurrencyMode": "OPTIMISTIC"
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(mask_concurrency["databaseEdition"], "ENTERPRISE");
    expect_eq!(mask_concurrency["concurrencyMode"], "OPTIMISTIC");

    let (status, mask_edition) = send_oneshot(
        &router,
        Method::PATCH,
        &format!("{admin_url}?updateMask=databaseEdition"),
        Some(json!({
            "databaseEdition": "STANDARD",
            "concurrencyMode": "OPTIMISTIC"
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(mask_edition["databaseEdition"], "STANDARD");
    expect_eq!(mask_edition["concurrencyMode"], "PESSIMISTIC");

    let (status, mask_snake) = send_oneshot(
        &router,
        Method::PATCH,
        &format!("{admin_url}?updateMask=database_edition,concurrency_mode"),
        Some(json!({
            "databaseEdition": "ENTERPRISE",
            "concurrencyMode": "PESSIMISTIC"
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(mask_snake["databaseEdition"], "ENTERPRISE");
    expect_eq!(mask_snake["concurrencyMode"], "PESSIMISTIC");

    for bad_mask in ["", "unknownField", "databaseEdition,"] {
        let (status, err) = send_oneshot(
            &router,
            Method::PATCH,
            &format!("{admin_url}?updateMask={bad_mask}"),
            Some(json!({ "concurrencyMode": "OPTIMISTIC" })),
        )
        .await?;
        expect_eq!(status, StatusCode::BAD_REQUEST, "mask: {bad_mask}");
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");
    }

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_rest_masks_read_time_consistency_and_create_document_slash_id() -> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();
    let docs_root = "/v1/projects/p/databases/(default)/documents";

    // 1. Empty mask.fieldPaths= on CREATE returns metadata only (no fields).
    let (status, created_empty_mask) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/items?documentId=i1&mask.fieldPaths="),
        Some(json!({ "fields": { "v": { "integerValue": "1" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_that!(created_empty_mask.get("fields"), none());
    let t1 = created_empty_mask["updateTime"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. Empty mask.fieldPaths= on GET and LIST returns metadata only.
    let (status, got_empty_mask) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items/i1?mask.fieldPaths="),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_that!(got_empty_mask.get("fields"), none());

    let (status, listed_empty_mask) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items?mask.fieldPaths="),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_that!(listed_empty_mask["documents"][0].get("fields"), none());

    // 3. Mixed empty + non-empty mask/updateMask entries must fail with 400 INVALID_ARGUMENT, while
    //    sole empty updateMask.fieldPaths= preserves existing fields.
    let (status, mixed_mask_err) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items/i1?mask.fieldPaths=v&mask.fieldPaths="),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);
    expect_eq!(mixed_mask_err["error"]["status"], "INVALID_ARGUMENT");

    let (status, mixed_update_mask_err) = send_oneshot(
        &router,
        Method::PATCH,
        &format!("{docs_root}/items/i1?updateMask.fieldPaths=v&updateMask.fieldPaths="),
        Some(json!({ "fields": { "v": { "integerValue": "2" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);
    expect_eq!(mixed_update_mask_err["error"]["status"], "INVALID_ARGUMENT");

    let (status, noop_patch) = send_oneshot(
        &router,
        Method::PATCH,
        &format!("{docs_root}/items/i1?updateMask.fieldPaths="),
        Some(json!({ "fields": { "other": { "stringValue": "ignored" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(noop_patch["fields"]["v"]["integerValue"], "1");
    expect_that!(noop_patch["fields"].get("other"), none());

    // 4. Update i1 to v=2 and create i2; readTime=t1 must still observe the historical snapshot.
    let (status, _) = send_oneshot(
        &router,
        Method::PATCH,
        &format!("{docs_root}/items/i1"),
        Some(json!({ "fields": { "v": { "integerValue": "2" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);

    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/items?documentId=i2"),
        Some(json!({ "fields": { "v": { "integerValue": "10" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);

    let encoded_t1 = t1.replace(':', "%3A");
    let (status, get_at_t1) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items/i1?readTime={encoded_t1}"),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(get_at_t1["fields"]["v"]["integerValue"], "1");

    let (status, missing_at_t1) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items/i2?readTime={encoded_t1}"),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    expect_eq!(missing_at_t1["error"]["status"], "NOT_FOUND");

    let (status, list_at_t1) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items?readTime={encoded_t1}"),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(list_at_t1["documents"].as_array().unwrap().len(), 1);
    expect_eq!(
        list_at_t1["documents"][0]["fields"]["v"]["integerValue"],
        "1"
    );

    // 5. Invalid/unsupported consistency selectors on GET and :listCollectionIds.
    let (status, bad_rt) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items/i1?readTime=not-a-timestamp"),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);
    expect_eq!(bad_rt["error"]["status"], "INVALID_ARGUMENT");

    let (status, txn_get) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items/i1?transaction=AAEC"),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_IMPLEMENTED);
    expect_eq!(txn_get["error"]["status"], "UNIMPLEMENTED");

    let (status, txn_list) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items?transaction=AAEC"),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_IMPLEMENTED);
    expect_eq!(txn_list["error"]["status"], "UNIMPLEMENTED");

    let (status, conflict_sel) = send_oneshot(
        &router,
        Method::GET,
        &format!("{docs_root}/items/i1?readTime={encoded_t1}&transaction=AAEC"),
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);
    expect_eq!(conflict_sel["error"]["status"], "INVALID_ARGUMENT");

    let (status, list_cols_rt) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}:listCollectionIds"),
        Some(json!({ "readTime": t1 })),
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_IMPLEMENTED);
    expect_eq!(list_cols_rt["error"]["status"], "UNIMPLEMENTED");

    // 6. CreateDocument must reject documentId containing '/'.
    for bad_doc_id in ["alice/posts/p1", "alice/posts"] {
        let (status, err) = send_oneshot(
            &router,
            Method::POST,
            &format!("{docs_root}/users?documentId={bad_doc_id}"),
            Some(json!({ "fields": {} })),
        )
        .await?;
        expect_eq!(status, StatusCode::BAD_REQUEST, "doc_id: {bad_doc_id}");
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");
    }

    Ok(())
}

async fn send_raw_oneshot(
    router: &Router,
    method: Method,
    uri: &str,
    json_body: Option<serde_json::Value>,
) -> Result<(StatusCode, HeaderMap, Bytes)> {
    let mut builder = Request::builder().method(method).uri(uri);
    let body = if let Some(val) = json_body {
        builder = builder.header("content-type", "application/json");
        Body::from(serde_json::to_vec(&val)?)
    } else {
        Body::empty()
    };
    let resp = router.clone().oneshot(builder.body(body)?).await?;
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await?;
    Ok((status, headers, bytes))
}

#[gtest]
#[tokio::test]
async fn test_patch_database_update_mask_preserves_unmasked_concurrency_and_single_sse_and_snake_case()
-> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();

    // 1. Configure (default) as ENTERPRISE + PESSIMISTIC.
    let (status, _) = send_oneshot(
        &router,
        Method::PATCH,
        "/v1/projects/p/databases/(default)",
        Some(json!({ "databaseEdition": "ENTERPRISE" })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = send_oneshot(
        &router,
        Method::PATCH,
        "/v1/projects/p/databases/(default)",
        Some(json!({ "concurrencyMode": "PESSIMISTIC" })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["databaseEdition"], "ENTERPRISE");
    assert_eq!(body["concurrencyMode"], "PESSIMISTIC");

    // 2. PATCH with updateMask=databaseEdition only must preserve explicit PESSIMISTIC
    //    concurrencyMode.
    let (status, masked_body) = send_oneshot(
        &router,
        Method::PATCH,
        "/v1/projects/p/databases/(default)?updateMask=databaseEdition",
        Some(json!({ "databaseEdition": "ENTERPRISE" })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        masked_body["concurrencyMode"], "PESSIMISTIC",
        "updateMask=databaseEdition on already-ENTERPRISE database must not reset PESSIMISTIC to \
         OPTIMISTIC"
    );

    // 3. Single PATCH changing edition (and implicitly concurrency) must emit at most one
    //    database_config_changed SSE event.
    let (status, _) = send_oneshot(
        &router,
        Method::GET,
        "/v1/projects/p/databases/db-multi",
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK);

    let sse_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/emulator/v1/events")
                .body(Body::empty())?,
        )
        .await?;
    assert_eq!(sse_res.status(), StatusCode::OK);
    let mut sse_stream = sse_res.into_body().into_data_stream();

    let (status, _) = send_oneshot(
        &router,
        Method::PATCH,
        "/v1/projects/p/databases/db-multi",
        Some(json!({ "databaseEdition": "ENTERPRISE" })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);

    // Sentinel document write so we know all prior SSE events have been flushed.
    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        "/v1/projects/p/databases/db-multi/documents/items?documentId=s1",
        Some(json!({ "fields": {} })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);

    let mut sse_text = String::new();
    while !sse_text.contains("\"documents_changed\"") {
        let chunk = tokio::time::timeout(Duration::from_secs(2), sse_stream.next())
            .await
            .expect("timed out waiting for SSE sentinel")
            .expect("SSE stream ended unexpectedly")?;
        sse_text.push_str(&String::from_utf8_lossy(&chunk));
    }
    assert_eq!(
        sse_text.matches("\"database_config_changed\"").count(),
        1,
        "expected exactly 1 database_config_changed SSE event for single PATCH, got SSE \
         stream:\n{sse_text}"
    );

    // 4. ProtoJSON snake_case field names (`database_edition`, `concurrency_mode`) and snake_case
    //    updateMask paths must be accepted.
    let (status, snake_body) = send_oneshot(
        &router,
        Method::PATCH,
        "/v1/projects/p/databases/db-snake?updateMask=database_edition",
        Some(json!({ "database_edition": "ENTERPRISE" })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(snake_body["databaseEdition"], "ENTERPRISE");

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_rest_invalid_percent_encoding_and_snake_read_time_return_json_errors() -> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();

    // 1. Invalid UTF-8 percent-encoding (%FF) and malformed hex (%ZZ) across v1 REST, /emulator/v1,
    //    and Admin routes must return structured JSON error envelopes (`application/json`,
    //    `INVALID_ARGUMENT`), not plain-text rejections.
    for (method, uri) in [
        (
            Method::GET,
            "/v1/projects/p/databases/(default)/documents/col/%FF",
        ),
        (
            Method::DELETE,
            "/emulator/v1/projects/p/databases/(default)/documents/col/%FF",
        ),
        (Method::GET, "/v1/projects/p%ZZ/databases/(default)"),
    ] {
        let (status, headers, bytes) = send_raw_oneshot(&router, method.clone(), uri, None).await?;
        assert_eq!(status, StatusCode::BAD_REQUEST, "uri: {uri}");
        let content_type = headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            content_type.starts_with("application/json"),
            "expected application/json error envelope for {method} {uri}, got \
             content-type={content_type:?} body={:?}",
            String::from_utf8_lossy(&bytes)
        );
        let parsed: serde_json::Value = serde_json::from_slice(&bytes)?;
        assert_eq!(parsed["error"]["status"], "INVALID_ARGUMENT", "uri: {uri}");
    }

    // 2. Snake_case `?read_time=` query parameter must be parsed and validated just like
    //    `?readTime=` (not silently ignored!).
    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        "/v1/projects/p/databases/(default)/documents/col?documentId=d1",
        Some(json!({ "fields": { "v": { "integerValue": "1" } } })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);

    let (status, snake_rt_body) = send_oneshot(
        &router,
        Method::GET,
        "/v1/projects/p/databases/(default)/documents/col/d1?read_time=not-a-timestamp",
        None,
    )
    .await?;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "invalid ?read_time= must be rejected with 400 INVALID_ARGUMENT instead of silently \
         ignored: {snake_rt_body}"
    );
    assert_eq!(snake_rt_body["error"]["status"], "INVALID_ARGUMENT");

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_rest_unimplemented_request_options_and_new_database_admin_fields() -> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();

    // 1. Document REST endpoints reject `requestOptions.requestTags` (camelCase and snake_case)
    //    with 501 UNIMPLEMENTED rather than silently ignoring them.
    for query in [
        "requestOptions.requestTags=tag1",
        "request_options.request_tags=tag1",
    ] {
        let (status, body) = send_oneshot(
            &router,
            Method::GET,
            &format!("/v1/projects/p/databases/(default)/documents/col/d1?{query}"),
            None,
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "query: {query}");
        assert_eq!(body["error"]["status"], "UNIMPLEMENTED");
    }

    // 2. PATCH Database rejects new admin/v1 Database fields when sent directly without updateMask
    //    or when named in updateMask, while preserving masked updates when omitted from updateMask.
    for payload in [
        json!({ "firestoreDataAccessMode": "DATA_ACCESS_MODE_ENABLED" }),
        json!({ "firestore_data_access_mode": "DATA_ACCESS_MODE_ENABLED" }),
        json!({ "mongodbCompatibleDataAccessMode": "DATA_ACCESS_MODE_DISABLED" }),
        json!({ "mongodb_compatible_data_access_mode": "DATA_ACCESS_MODE_DISABLED" }),
        json!({ "realtimeUpdatesMode": "REALTIME_UPDATES_MODE_ENABLED" }),
        json!({ "realtime_updates_mode": "REALTIME_UPDATES_MODE_ENABLED" }),
    ] {
        let (status, body) = send_oneshot(
            &router,
            Method::PATCH,
            "/v1/projects/p/databases/db-new-fields",
            Some(payload.clone()),
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "payload: {payload}");
        assert_eq!(body["error"]["status"], "UNIMPLEMENTED");
    }

    for field in [
        "firestoreDataAccessMode",
        "firestore_data_access_mode",
        "mongodbCompatibleDataAccessMode",
        "mongodb_compatible_data_access_mode",
        "realtimeUpdatesMode",
        "realtime_updates_mode",
    ] {
        let (status, body) = send_oneshot(
            &router,
            Method::PATCH,
            &format!("/v1/projects/p/databases/db-new-fields?updateMask={field}"),
            Some(json!({})),
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "mask field: {field}");
        assert_eq!(body["error"]["status"], "UNIMPLEMENTED");
    }

    let (status, masked_ok) = send_oneshot(
        &router,
        Method::PATCH,
        "/v1/projects/p/databases/db-new-fields?updateMask=databaseEdition",
        Some(json!({
            "databaseEdition": "ENTERPRISE",
            "firestoreDataAccessMode": "DATA_ACCESS_MODE_ENABLED",
        })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(masked_ok["databaseEdition"], "ENTERPRISE");

    Ok(())
}

fn extract_export_filename(headers: &HeaderMap) -> String {
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/octet-stream")
    );
    let disposition = headers
        .get(header::CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .expect("Content-Disposition header should be present");
    let filename = disposition
        .strip_prefix("attachment; filename=\"")
        .and_then(|rest| rest.strip_suffix('"'))
        .expect("Content-Disposition should have attachment filename");
    assert!(filename.ends_with(".fsemu"), "filename={filename}");
    let stem = filename.strip_suffix(".fsemu").unwrap();
    let (_, utc) = stem
        .rsplit_once('-')
        .expect("export filename should end with -<UTC>.fsemu");
    assert_eq!(utc.len(), 16, "utc={utc}");
    assert_eq!(utc.as_bytes()[8], b'T');
    assert_eq!(utc.as_bytes()[15], b'Z');
    assert!(
        utc.bytes()
            .enumerate()
            .all(|(i, b)| i == 8 || i == 15 || b.is_ascii_digit()),
        "utc={utc}"
    );
    filename.to_string()
}

const SNAPSHOT_FILE_HEADER_LEN: usize = SNAPSHOT_MAGIC.len() + size_of::<u16>();
const SNAPSHOT_FRAME_PREFIX_LEN: usize = 1 + size_of::<u32>();
const SNAPSHOT_TRAILER_LEN: usize = size_of::<u32>() + EOF_MAGIC.len();

fn duplicate_frame_at(snapshot: &[u8], frame_index: usize, expected_tag: u8) -> Vec<u8> {
    let mut offset = SNAPSHOT_FILE_HEADER_LEN;
    for _ in 0..frame_index {
        let len = u32::from_le_bytes(
            snapshot[offset + 1..offset + SNAPSHOT_FRAME_PREFIX_LEN]
                .try_into()
                .unwrap(),
        ) as usize;
        offset += SNAPSHOT_FRAME_PREFIX_LEN + len;
    }
    assert_eq!(snapshot[offset], expected_tag);
    let frame_len = u32::from_le_bytes(
        snapshot[offset + 1..offset + SNAPSHOT_FRAME_PREFIX_LEN]
            .try_into()
            .unwrap(),
    ) as usize;
    let frame_end = offset + SNAPSHOT_FRAME_PREFIX_LEN + frame_len;

    let mut out = Vec::with_capacity(snapshot.len() + (frame_end - offset));
    out.extend_from_slice(&snapshot[..frame_end]);
    out.extend_from_slice(&snapshot[offset..]);
    out
}

fn duplicate_first_database_frame(single_db_snapshot: &[u8]) -> Vec<u8> {
    duplicate_frame_at(single_db_snapshot, 1, 0x02)
}

fn duplicate_first_document_frame(single_doc_snapshot: &[u8]) -> Vec<u8> {
    duplicate_frame_at(single_doc_snapshot, 2, 0x03)
}

#[gtest]
#[tokio::test(start_paused = true)]
async fn test_contention_get_delete_and_database_query_validation() -> Result<()> {
    use emulator_database::{
        read_consistency::ReadConsistency,
        reference::{DocumentRef, RootRef},
    };
    use googleapis::google::firestore::v1::{Document, TransactionOptions, Value, Write, write};

    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();

    // 1. Empty project snapshot returns 200 `{ "databases": [] }`.
    let (status, empty_snap) =
        send_oneshot(&router, Method::GET, "/emulator/v1/contention", None).await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(empty_snap, json!({ "databases": [] }));

    // 2. Valid absent database returns empty without lazily creating the database.
    let (status, absent_snap) = send_oneshot(
        &router,
        Method::GET,
        "/emulator/v1/contention?database=projects%2Fp%2Fdatabases%2Fabsent",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(absent_snap, json!({ "databases": [] }));
    let (status, absent_del) = send_oneshot(
        &router,
        Method::DELETE,
        "/emulator/v1/contention?database=projects/p/databases/absent",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(absent_del, json!({}));
    expect_true!(project.database_names().await.is_empty());

    // 3. Malformed or unrecognized query parameters return 400 INVALID_ARGUMENT on GET and DELETE.
    for bad_uri in [
        "/emulator/v1/contention?database=",
        "/emulator/v1/contention?database",
        "/emulator/v1/contention?database=not-a-db",
        "/emulator/v1/contention?database=projects/p/databases/(default)/documents/c/d",
        "/emulator/v1/contention?database=projects/p/databases/a&database=projects/p/databases/b",
        "/emulator/v1/contention?database=projects%ZZp",
    ] {
        for method in [Method::GET, Method::DELETE] {
            let (status, err_json) = send_oneshot(&router, method, bad_uri, None).await?;
            expect_eq!(status, StatusCode::BAD_REQUEST);
            expect_eq!(err_json["error"]["status"], "INVALID_ARGUMENT");
        }
    }
    for (bad_uri, key) in [
        ("/emulator/v1/contention?db=projects/p/databases/a", "db"),
        (
            "/emulator/v1/contention?databases=projects/p/databases/a",
            "databases",
        ),
        (
            "/emulator/v1/contention?database=projects/p/databases/a&extra=1",
            "extra",
        ),
    ] {
        for method in [Method::GET, Method::DELETE] {
            let (status, err_json) = send_oneshot(&router, method, bad_uri, None).await?;
            expect_eq!(status, StatusCode::BAD_REQUEST);
            expect_eq!(err_json["error"]["status"], "INVALID_ARGUMENT");
            expect_eq!(
                err_json["error"]["message"],
                format!("Unsupported query parameter: {key}")
            );
        }
    }

    // 4. Populate active contention + timeout history across two databases (`db-a` and `db-b`).
    let root_a: RootRef = "projects/p/databases/db-a".parse()?;
    let root_b: RootRef = "projects/p/databases/db-b".parse()?;
    let db_a = project.database(&root_a).await;
    let db_b = project.database(&root_b).await;

    let doc_a: DocumentRef = "projects/p/databases/db-a/documents/c/d1".parse()?;
    let doc_b: DocumentRef = "projects/p/databases/db-b/documents/c/d1".parse()?;

    // Cause a write timeout on `db-b` so `db-b` has non-zero summary counter & event.
    let b_hold = db_b.new_txn(TransactionOptions::READ_WRITE).await?;
    let b_wait = db_b.new_txn(TransactionOptions::READ_WRITE).await?;
    let _unused = db_b
        .get_doc(&doc_b, ReadConsistency::Transaction(b_hold))
        .await?;
    let mut b_commit_task = tokio::spawn({
        let db_b = db_b.clone();
        let doc_b = doc_b.clone();
        async move {
            db_b.commit(
                vec![Write {
                    operation: Some(write::Operation::Update(Document {
                        name: doc_b.to_string(),
                        fields: std::collections::HashMap::from([(
                            "k".to_string(),
                            Value::integer(1),
                        )]),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
                Some(b_wait),
            )
            .await
        }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    let b_res = (&mut b_commit_task).await?;
    expect_pred!(b_res.is_err());
    db_b.rollback(b_hold).await?;

    // Cause a write timeout on `db-a` (history=1), plus keep an active blocker + parked waiter!
    let a_timeout_hold = db_a.new_txn(TransactionOptions::READ_WRITE).await?;
    let a_timeout_wait = db_a.new_txn(TransactionOptions::READ_WRITE).await?;
    let _unused = db_a
        .get_doc(&doc_a, ReadConsistency::Transaction(a_timeout_hold))
        .await?;
    let a_to_task = tokio::spawn({
        let db_a = db_a.clone();
        let doc_a = doc_a.clone();
        async move {
            db_a.commit(
                vec![Write {
                    operation: Some(write::Operation::Update(Document {
                        name: doc_a.to_string(),
                        fields: std::collections::HashMap::from([(
                            "k".to_string(),
                            Value::integer(1),
                        )]),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
                Some(a_timeout_wait),
            )
            .await
        }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(2)).await;
    let _unused = a_to_task.await?;
    db_a.rollback(a_timeout_hold).await?;

    let a_hold = db_a.new_txn(TransactionOptions::READ_WRITE).await?;
    let a_wait = db_a.new_txn(TransactionOptions::READ_WRITE).await?;
    let _unused = db_a
        .get_doc(&doc_a, ReadConsistency::Transaction(a_hold))
        .await?;
    let a_wait_task = tokio::spawn({
        let db_a = db_a.clone();
        let doc_a = doc_a.clone();
        async move {
            db_a.commit(
                vec![Write {
                    operation: Some(write::Operation::Update(Document {
                        name: doc_a.to_string(),
                        fields: std::collections::HashMap::from([(
                            "k".to_string(),
                            Value::integer(2),
                        )]),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
                Some(a_wait),
            )
            .await
        }
    });
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(150)).await;

    // 5. `GET /emulator/v1/contention` returns sorted snapshots for both databases.
    let (status, all_snap) =
        send_oneshot(&router, Method::GET, "/emulator/v1/contention", None).await?;
    expect_eq!(status, StatusCode::OK);
    let dbs = all_snap["databases"].as_array().expect("databases array");
    expect_eq!(dbs.len(), 2);
    expect_eq!(dbs[0]["database"], "projects/p/databases/db-a/documents");
    expect_eq!(dbs[1]["database"], "projects/p/databases/db-b/documents");

    expect_eq!(dbs[0]["summary"]["timeoutsTotal"], 1);
    expect_eq!(dbs[0]["totalContendedDocuments"], 1);
    expect_eq!(dbs[0]["truncated"], false);
    let doc_snap = &dbs[0]["contendedDocuments"][0];
    expect_eq!(doc_snap["document"], doc_a.to_string());
    expect_eq!(doc_snap["readerCount"], 1);
    expect_eq!(doc_snap["readers"][0]["kind"], "PESSIMISTIC_TXN");
    expect_eq!(doc_snap["readers"][0]["state"], "ACTIVE");
    expect_eq!(doc_snap["readers"][0]["retained"], true);
    expect_eq!(doc_snap["readers"][0]["txnId"], a_hold.to_string());
    expect_eq!(doc_snap["waiterCount"], 1);
    expect_eq!(doc_snap["waiters"][0]["kind"], "PESSIMISTIC_TXN");
    expect_eq!(doc_snap["waiters"][0]["mode"], "WRITE");
    expect_eq!(doc_snap["waiters"][0]["waitedMs"], 150);
    expect_eq!(doc_snap["waiters"][0]["txnId"], a_wait.to_string());

    // 6. Filtered `GET` with encoded `?database=` and `/documents` normalization.
    let (status, filtered_snap) = send_oneshot(
        &router,
        Method::GET,
        "/emulator/v1/contention?database=projects%2Fp%2Fdatabases%2Fdb-a%2Fdocuments",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    let fdbs = filtered_snap["databases"].as_array().unwrap();
    expect_eq!(fdbs.len(), 1);
    expect_eq!(fdbs[0]["database"], "projects/p/databases/db-a/documents");

    // 7. Scoped `DELETE` clears `db-a` history/counters ONLY, preserving active locks and `db-b`.
    let (status, del_a) = send_oneshot(
        &router,
        Method::DELETE,
        "/emulator/v1/contention?database=projects/p/databases/db-a",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(del_a, json!({}));

    let (status, after_del_a) =
        send_oneshot(&router, Method::GET, "/emulator/v1/contention", None).await?;
    expect_eq!(status, StatusCode::OK);
    let dbs = after_del_a["databases"].as_array().unwrap();
    expect_eq!(dbs[0]["summary"]["timeoutsTotal"], 0);
    expect_eq!(dbs[0]["recentEvents"].as_array().unwrap().len(), 0);
    expect_eq!(dbs[0]["totalContendedDocuments"], 1);
    expect_eq!(dbs[0]["contendedDocuments"][0]["waiterCount"], 1);
    expect_eq!(dbs[1]["summary"]["timeoutsTotal"], 1);

    // 8. Unscoped `DELETE` clears `db-b` too while keeping `db-a`'s active locks intact.
    let (status, del_all) =
        send_oneshot(&router, Method::DELETE, "/emulator/v1/contention", None).await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(del_all, json!({}));
    let (status, after_del_all) =
        send_oneshot(&router, Method::GET, "/emulator/v1/contention", None).await?;
    expect_eq!(status, StatusCode::OK);
    let dbs = after_del_all["databases"].as_array().unwrap();
    expect_eq!(dbs[0]["totalContendedDocuments"], 1);
    expect_eq!(dbs[1]["summary"]["timeoutsTotal"], 0);

    // Clean up pending waiter cleanly.
    db_a.rollback(a_hold).await?;
    let _unused = a_wait_task.await?;

    Ok(())
}

#[gtest]
#[tokio::test(start_paused = true)]
async fn test_contention_sse_events_resync_heartbeat_and_drop_cleanup() -> Result<()> {
    use emulator_database::{
        read_consistency::ReadConsistency,
        reference::{DocumentRef, RootRef},
    };
    use googleapis::google::firestore::v1::{Document, TransactionOptions, Value, Write, write};

    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();

    // 1. Open SSE stream and verify subscriber count increments, then heartbeat fires at 15s.
    expect_eq!(project.contention_subscriber_count(), 0);
    let sse_res = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/emulator/v1/contention/events")
                .body(Body::empty())?,
        )
        .await?;
    expect_eq!(sse_res.status(), StatusCode::OK);
    expect_eq!(project.contention_subscriber_count(), 1);
    let mut sse_stream = sse_res.into_body().into_data_stream();

    let before_hb = tokio::time::timeout(Duration::from_secs(14), sse_stream.next()).await;
    expect_pred!(before_hb.is_err());
    let hb_chunk = tokio::time::timeout(Duration::from_secs(2), sse_stream.next())
        .await
        .expect("contention SSE keep-alive heartbeat should fire at 15s")
        .expect("contention SSE stream open")?;
    expect_that!(
        String::from_utf8_lossy(&hb_chunk).as_ref(),
        contains_substring(": heartbeat")
    );

    // 2. Trigger lock contention and verify `event: contention` (`contention_changed`).
    let root: RootRef = "projects/p/databases/(default)".parse()?;
    let db = project.database(&root).await;
    let doc_ref: DocumentRef = "projects/p/databases/(default)/documents/c/d1".parse()?;
    let hold_txn = db.new_txn(TransactionOptions::READ_WRITE).await?;
    let wait_txn = db.new_txn(TransactionOptions::READ_WRITE).await?;
    let _unused = db
        .get_doc(&doc_ref, ReadConsistency::Transaction(hold_txn))
        .await?;
    let wait_task = tokio::spawn({
        let db = db.clone();
        let doc_ref = doc_ref.clone();
        async move {
            db.commit(
                vec![Write {
                    operation: Some(write::Operation::Update(Document {
                        name: doc_ref.to_string(),
                        fields: std::collections::HashMap::from([(
                            "k".to_string(),
                            Value::integer(1),
                        )]),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
                Some(wait_txn),
            )
            .await
        }
    });
    tokio::task::yield_now().await;

    let ev_chunk = tokio::time::timeout(Duration::from_secs(2), sse_stream.next())
        .await
        .expect("contention_changed event")
        .expect("stream item")?;
    let ev_text = String::from_utf8_lossy(&ev_chunk);
    expect_that!(ev_text.as_ref(), contains_substring("event: contention"));
    expect_that!(
        ev_text.as_ref(),
        contains_substring("\"type\":\"contention_changed\"")
    );
    expect_that!(
        ev_text.as_ref(),
        contains_substring("\"database\":\"projects/p/databases/(default)/documents\"")
    );

    // 3. Clearing database emits `database_cleared` on contention SSE stream.
    let (status, _) = send_oneshot(
        &router,
        Method::DELETE,
        "/emulator/v1/projects/p/databases/(default)",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    let _unused = wait_task.await?;
    let clear_chunk = tokio::time::timeout(Duration::from_secs(2), sse_stream.next())
        .await
        .expect("database_cleared event")
        .expect("stream item")?;
    let clear_text = String::from_utf8_lossy(&clear_chunk);
    expect_that!(clear_text.as_ref(), contains_substring("event: contention"));
    expect_that!(
        clear_text.as_ref(),
        contains_substring("\"type\":\"database_cleared\"")
    );

    // 4. Lagging beyond the 512-event broadcast buffer emits `event: resync`.
    for i in 0..520u32 {
        let lag_root: RootRef = format!("projects/p/databases/lag-{i}").parse()?;
        let _lag_db = project.database(&lag_root).await;
        project.clear_database(&lag_root).await;
    }
    let mut saw_resync = false;
    while let Ok(Some(Ok(chunk))) =
        tokio::time::timeout(Duration::from_millis(50), sse_stream.next()).await
    {
        let text = String::from_utf8_lossy(&chunk);
        if text.contains("event: resync") && text.contains("\"type\":\"resync\"") {
            saw_resync = true;
            break;
        }
    }
    expect_true!(saw_resync);

    // 5. Dropping the SSE stream decrements the lock-free subscriber counter back to zero.
    drop(sse_stream);
    expect_eq!(project.contention_subscriber_count(), 0);

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_ui_contention_asset_and_api_coexistence() -> Result<()> {
    let (_project, client, base_url) = spawn_server(false).await?;

    #[cfg(feature = "ui")]
    {
        let js_res = client
            .get(format!("{base_url}/ui/components/contention.js"))
            .send()
            .await?;
        expect_eq!(js_res.status(), StatusCode::OK);
        expect_eq!(
            js_res
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("text/javascript; charset=utf-8")
        );
        let js_body = js_res.text().await?;
        expect_that!(
            js_body,
            contains_substring("export function renderContention")
        );

        let spa_contention = client
            .get(format!(
                "{base_url}/projects/demo/databases/(default)/contention"
            ))
            .send()
            .await?;
        expect_eq!(spa_contention.status(), StatusCode::OK);
        expect_eq!(
            spa_contention
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok()),
            Some("text/html; charset=utf-8")
        );
    }

    let get_res = client
        .get(format!(
            "{base_url}/emulator/v1/contention?database=projects%2Fp%2Fdatabases%2F%28default%29%\
             2Fdocuments"
        ))
        .send()
        .await?;
    expect_eq!(get_res.status(), StatusCode::OK);
    let snap: serde_json::Value = get_res.json().await?;
    expect_eq!(snap, json!({ "databases": [] }));

    let del_res = client
        .delete(format!("{base_url}/emulator/v1/contention"))
        .send()
        .await?;
    expect_eq!(del_res.status(), StatusCode::OK);
    let del_body: serde_json::Value = del_res.json().await?;
    expect_eq!(del_body, json!({}));

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_protocol_fixes_database_metadata_run_query_snake_case_and_non_creating_delete()
-> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();

    // 1. Subscribe to project SSE events before deleting nonexistent collection/document paths.
    let mut sse_rx = project.subscribe_project_events();

    for nonexistent_ref in [
        "/emulator/v1/projects/absent-proj/databases/(default)/documents/items",
        "/emulator/v1/projects/absent-proj/databases/(default)/documents/items/doc1",
        "/emulator/v1/projects/absent-proj/databases/(default)",
    ] {
        let (status, body) = send_oneshot(&router, Method::DELETE, nonexistent_ref, None).await?;
        expect_eq!(status, StatusCode::OK, "uri: {nonexistent_ref}");
        expect_eq!(body, json!({}), "uri: {nonexistent_ref}");
    }
    expect_true!(project.database_names().await.is_empty());
    expect_pred!(sse_rx.try_recv().is_err());

    // 2. DatabaseMetadata.name uses Admin API v1 format (`projects/{p}/databases/{d}` without
    //    `/documents`), while `GET /emulator/v1` preserves `RootRef` (`/documents`).
    let (status, meta) =
        send_oneshot(&router, Method::GET, "/v1/projects/p1/databases/db1", None).await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(meta["name"], "projects/p1/databases/db1");

    let (status, patched_meta) = send_oneshot(
        &router,
        Method::PATCH,
        "/v1/projects/p1/databases/db1",
        Some(json!({ "databaseEdition": "ENTERPRISE" })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(patched_meta["name"], "projects/p1/databases/db1");

    let (status, emu_dbs) = send_oneshot(&router, Method::GET, "/emulator/v1", None).await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(emu_dbs, json!(["projects/p1/databases/db1/documents"]));

    // 3. Deleting an existing collection/document via `/emulator/v1/{*ref}` still deletes data.
    let docs_root = "/v1/projects/p1/databases/db1/documents";
    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/items?documentId=d1"),
        Some(json!({ "fields": { "x": { "integerValue": "1" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/items?documentId=d2"),
        Some(json!({ "fields": { "x": { "integerValue": "2" } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);

    let (status, _) = send_oneshot(
        &router,
        Method::DELETE,
        "/emulator/v1/projects/p1/databases/db1/documents/items/d1",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    let (status, _) =
        send_oneshot(&router, Method::GET, &format!("{docs_root}/items/d1"), None).await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) =
        send_oneshot(&router, Method::GET, &format!("{docs_root}/items/d2"), None).await?;
    expect_eq!(status, StatusCode::OK);

    let (status, _) = send_oneshot(
        &router,
        Method::DELETE,
        "/emulator/v1/projects/p1/databases/db1/documents/items",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    let (status, _) =
        send_oneshot(&router, Method::GET, &format!("{docs_root}/items/d2"), None).await?;
    expect_eq!(status, StatusCode::NOT_FOUND);

    // 4. `:runQuery` enforces strict camelCase (`structuredQuery` / `findNearest`): snake_case
    //    variants return 400 INVALID_ARGUMENT, while camelCase `structuredQuery.findNearest` object
    //    returns 501 UNIMPLEMENTED.
    for snake_payload in [
        json!({
            "structured_query": {
                "from": [{ "collectionId": "items" }],
                "find_nearest": { "limit": 1 }
            }
        }),
        json!({
            "structured_query": {
                "from": [{ "collectionId": "items" }],
                "findNearest": { "limit": 1 }
            }
        }),
        json!({
            "structuredQuery": {
                "from": [{ "collectionId": "items" }],
                "find_nearest": { "limit": 1 }
            }
        }),
    ] {
        let (status, err) = send_oneshot(
            &router,
            Method::POST,
            &format!("{docs_root}:runQuery"),
            Some(snake_payload.clone()),
        )
        .await?;
        expect_eq!(status, StatusCode::BAD_REQUEST, "payload: {snake_payload}");
        expect_eq!(err["error"]["code"], 400, "payload: {snake_payload}");
        expect_eq!(
            err["error"]["status"],
            "INVALID_ARGUMENT",
            "payload: {snake_payload}"
        );
    }

    let (status, err) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}:runQuery"),
        Some(json!({
            "structuredQuery": {
                "from": [{ "collectionId": "items" }],
                "findNearest": { "limit": 1 }
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_IMPLEMENTED);
    expect_eq!(err["error"]["code"], 501);
    expect_eq!(err["error"]["status"], "UNIMPLEMENTED");

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_emulator_export_targets_filenames_and_errors() -> Result<()> {
    let (_project, client, _base) = spawn_server(false).await?;

    // 1. Export on an empty emulator returns 200 OK with generic snapshot filename and imports as
    //    no-op.
    let empty_export = client.get("/emulator/v1/export").send().await?;
    expect_eq!(empty_export.status(), StatusCode::OK);
    let empty_filename = extract_export_filename(empty_export.headers());
    expect_that!(empty_filename, starts_with("firestore-emulator-snapshot-"));
    let empty_bytes = empty_export.bytes().await?;
    let empty_import = client
        .post("/emulator/v1/import")
        .octet_stream(empty_bytes)
        .send()
        .await?;
    expect_eq!(empty_import.status(), StatusCode::OK);
    let empty_summary: serde_json::Value = empty_import.json().await?;
    expect_eq!(
        empty_summary,
        json!({ "databases": [], "totalDatabases": 0, "totalDocuments": 0 })
    );

    // 2. Seed one database; all-database export still uses generic filename, whereas explicit and
    //    deduplicated repeated single-database exports use <project>-<database>-<UTC>.fsemu.
    let res = client
        .get("/v1/projects/demo/databases/(default)")
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);

    let all_with_one_db = client.get("/emulator/v1/export").send().await?;
    expect_eq!(all_with_one_db.status(), StatusCode::OK);
    let all_one_filename = extract_export_filename(all_with_one_db.headers());
    expect_that!(
        all_one_filename,
        starts_with("firestore-emulator-snapshot-")
    );

    for query in [
        "database=projects/demo/databases/(default)",
        "database=projects/demo/databases/(default)/documents",
        "database=projects%2Fdemo%2Fdatabases%2F(default)",
        "database=projects/demo/databases/(default)&database=projects/demo/databases/(default)/\
         documents",
    ] {
        let single = client
            .get(format!("/emulator/v1/export?{query}"))
            .send()
            .await?;
        expect_eq!(single.status(), StatusCode::OK, "query: {query}");
        let filename = extract_export_filename(single.headers());
        expect_that!(filename, starts_with("demo-_default_-"), "query: {query}");
    }

    // 3. Multi-database explicit export uses the generic snapshot filename.
    let res = client
        .get("/v1/projects/demo/databases/analytics")
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);

    let multi = client
        .get(
            "/emulator/v1/export?database=projects/demo/databases/(default)&database=projects/\
             demo/databases/analytics",
        )
        .send()
        .await?;
    expect_eq!(multi.status(), StatusCode::OK);
    let multi_filename = extract_export_filename(multi.headers());
    expect_that!(multi_filename, starts_with("firestore-emulator-snapshot-"));

    // 4. Oversized project/database names sanitize to ASCII [A-Za-z0-9._-] and cap prefix at 200
    //    bytes so filenames stay within 255-byte NAME_MAX.
    let long_proj = "p".repeat(150);
    let long_db = format!("{}@(", "d".repeat(148));
    let encoded_db = long_db.replace('@', "%40");
    let create_long = client
        .get(format!("/v1/projects/{long_proj}/databases/{encoded_db}"))
        .send()
        .await?;
    expect_eq!(create_long.status(), StatusCode::OK);

    let long_export = client
        .get(format!(
            "/emulator/v1/export?database=projects/{long_proj}/databases/{encoded_db}"
        ))
        .send()
        .await?;
    expect_eq!(long_export.status(), StatusCode::OK);
    let long_filename = extract_export_filename(long_export.headers());
    expect_pred!(long_filename.len() <= 255);
    let prefix = long_filename
        .rsplit_once('-')
        .map(|(p, _)| p)
        .expect("filename should contain -<utc>.fsemu");
    expect_eq!(prefix.len(), 200);
    let all_ascii_filename_chars = prefix
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    expect_true!(all_ascii_filename_chars);

    // 5. Missing explicit database returns 404 NOT_FOUND without lazy creation.
    let missing = client
        .get("/emulator/v1/export?database=projects/demo/databases/ghost")
        .send()
        .await?;
    expect_eq!(missing.status(), StatusCode::NOT_FOUND);
    let missing_err: serde_json::Value = missing.json().await?;
    expect_eq!(missing_err["error"]["code"], 404);
    expect_eq!(missing_err["error"]["status"], "NOT_FOUND");

    let db_list: Vec<String> = client.get("/emulator/v1").send().await?.json().await?;
    expect_false!(db_list.iter().any(|d| d.contains("ghost")));

    // 6. Malformed query parameters return 400 INVALID_ARGUMENT.
    for bad_query in [
        "database",
        "database=",
        "foo=bar",
        "databases=projects/demo/databases/(default)",
        "database=not-a-root-ref",
        "database=projects/demo/databases/(default)/documents/users",
        "database=projects/demo/databases/.",
        "database=projects/demo/databases/..",
        "database=projects/demo/databases/__reserved__",
        "database=projects%2Fdemo%2Fdatabases%2Fbad%2Fsub",
        "database=%ZZ",
    ] {
        let bad = client
            .get(format!("/emulator/v1/export?{bad_query}"))
            .send()
            .await?;
        expect_eq!(bad.status(), StatusCode::BAD_REQUEST, "query: {bad_query}");
        let err: serde_json::Value = bad.json().await?;
        expect_eq!(err["error"]["code"], 400, "query: {bad_query}");
        expect_eq!(
            err["error"]["status"],
            "INVALID_ARGUMENT",
            "query: {bad_query}"
        );
        if bad_query == "foo=bar" {
            expect_eq!(err["error"]["message"], "Unsupported query parameter: foo");
        } else if bad_query == "database=" {
            expect_that!(
                err["error"]["message"].as_str().unwrap(),
                contains_substring("(expected projects/{project_id}/databases/{database_id})")
            );
        } else if bad_query == "database=not-a-root-ref" {
            expect_eq!(
                err["error"]["message"],
                "Invalid database resource name: not-a-root-ref (expected \
                 projects/{project_id}/databases/{database_id})"
            );
        }
    }

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_uniform_json_error_envelopes_405_head_413_logging_and_rest_debug_level() -> Result<()>
{
    use emulator_tracing::DefaultTracing;

    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router_without_logging = RouterBuilder::new(project).build();
    let tracing = DefaultTracing::start();
    let router_with_logging = RouterBuilder::new(project)
        .add_dynamic_tracing(tracing)
        .build();

    // 1. Unmatched `/emulator/v1/nonexistent` remains 404 NOT_FOUND JSON (not 405).
    let (status, headers, bytes) = send_raw_oneshot(
        &router_without_logging,
        Method::GET,
        "/emulator/v1/nonexistent",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    expect_that!(ct, starts_with("application/json"));
    let body: serde_json::Value = serde_json::from_slice(&bytes)?;
    expect_eq!(body["error"]["code"], 404);
    expect_eq!(body["error"]["status"], "NOT_FOUND");

    // 2. Fixed-path routes return uniform JSON 405 METHOD_NOT_ALLOWED with `Allow` header.
    for (router, method, uri, expected_allow) in [
        (
            &router_without_logging,
            Method::POST,
            "/emulator/v1",
            "GET, HEAD",
        ),
        (
            &router_without_logging,
            Method::POST,
            "/emulator/v1/events",
            "GET, HEAD",
        ),
        (
            &router_without_logging,
            Method::POST,
            "/emulator/v1/export",
            "GET, HEAD",
        ),
        (
            &router_without_logging,
            Method::GET,
            "/emulator/v1/import",
            "POST",
        ),
        (
            &router_without_logging,
            Method::POST,
            "/emulator/v1/contention",
            "GET, HEAD, DELETE",
        ),
        (
            &router_without_logging,
            Method::POST,
            "/emulator/v1/contention/events",
            "GET, HEAD",
        ),
        (
            &router_without_logging,
            Method::POST,
            "/v1/projects/p/databases/(default)",
            "GET, HEAD, PATCH",
        ),
        (
            &router_without_logging,
            Method::DELETE,
            "/v1/projects/p/databases/(default)",
            "GET, HEAD, PATCH",
        ),
        (
            &router_without_logging,
            Method::GET,
            "/v1/projects/p/databases/(default)/documents:listCollectionIds",
            "POST",
        ),
        (
            &router_without_logging,
            Method::GET,
            "/v1/projects/p/databases/(default)/documents:runQuery",
            "POST",
        ),
        (
            &router_with_logging,
            Method::GET,
            "/emulator/v1/logging/my-handle",
            "POST, DELETE",
        ),
    ] {
        let (status, headers, bytes) = send_raw_oneshot(router, method.clone(), uri, None).await?;
        expect_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {uri}");
        let ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        expect_that!(ct, starts_with("application/json"));
        expect_eq!(
            headers.get(header::ALLOW).and_then(|v| v.to_str().ok()),
            Some(expected_allow),
            "{method} {uri}"
        );
        let err: serde_json::Value = serde_json::from_slice(&bytes)?;
        expect_eq!(err["error"]["code"], 405, "{method} {uri}");
        expect_eq!(
            err["error"]["status"],
            "METHOD_NOT_ALLOWED",
            "{method} {uri}"
        );
    }

    // 3. `HEAD` remains supported (200 OK with empty body) on `get(...)` routes with fallbacks.
    for uri in [
        "/emulator/v1",
        "/emulator/v1/events",
        "/emulator/v1/export",
        "/emulator/v1/contention",
        "/emulator/v1/contention/events",
        "/v1/projects/p/databases/(default)",
    ] {
        let (status, _headers, bytes) =
            send_raw_oneshot(&router_without_logging, Method::HEAD, uri, None).await?;
        expect_eq!(status, StatusCode::OK, "HEAD {uri}");
        expect_true!(bytes.is_empty(), "HEAD {uri} must have empty body");
    }

    // 4. Unmounted `/emulator/v1/logging` returns JSON 501 UNIMPLEMENTED (never 400 Invalid
    //    reference from `emulator::router`'s `/{*ref}`), while mounted logging routes return 404
    //    JSON on unmatched logging subpaths.
    for (method, uri) in [
        (Method::GET, "/emulator/v1/logging"),
        (Method::GET, "/emulator/v1/logging/"),
        (Method::DELETE, "/emulator/v1/logging"),
        (Method::DELETE, "/emulator/v1/logging/"),
        (Method::POST, "/emulator/v1/logging/my-handle"),
        (Method::DELETE, "/emulator/v1/logging/my-handle"),
        (Method::DELETE, "/emulator/v1/logging/nested/path"),
    ] {
        let (status, headers, bytes) =
            send_raw_oneshot(&router_without_logging, method.clone(), uri, None).await?;
        expect_eq!(
            status,
            StatusCode::NOT_IMPLEMENTED,
            "unmounted {method} {uri}"
        );
        let ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        expect_that!(ct, starts_with("application/json"));
        let err: serde_json::Value = serde_json::from_slice(&bytes)?;
        expect_eq!(err["error"]["code"], 501, "unmounted {method} {uri}");
        expect_eq!(
            err["error"]["status"],
            "UNIMPLEMENTED",
            "unmounted {method} {uri}"
        );
    }

    for (method, uri) in [
        (Method::GET, "/emulator/v1/logging"),
        (Method::GET, "/emulator/v1/logging/"),
        (Method::DELETE, "/emulator/v1/logging"),
        (Method::DELETE, "/emulator/v1/logging/"),
        (Method::DELETE, "/emulator/v1/logging/nested/path"),
    ] {
        let (status, headers, bytes) =
            send_raw_oneshot(&router_with_logging, method.clone(), uri, None).await?;
        expect_eq!(status, StatusCode::NOT_FOUND, "mounted {method} {uri}");
        let ct = headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        expect_that!(ct, starts_with("application/json"));
        let err: serde_json::Value = serde_json::from_slice(&bytes)?;
        expect_eq!(err["error"]["code"], 404, "mounted {method} {uri}");
        expect_eq!(
            err["error"]["status"],
            "NOT_FOUND",
            "mounted {method} {uri}"
        );
    }

    // 5. Oversized bodies return JSON 413 RESOURCE_EXHAUSTED across `RestBytes` (document/query and
    //    logging handlers) AND `ApiJson` (`PATCH /v1/projects/.../databases/...`, fixing the 413 ->
    //    400 coercion bug).
    let oversized_projects_body = Bytes::from(vec![b' '; 50 * 1024 * 1024 + 1]);
    for (method, uri) in [
        (Method::PATCH, "/v1/projects/p/databases/(default)"),
        (
            Method::POST,
            "/v1/projects/p/databases/(default)/documents/items?documentId=huge",
        ),
        (
            Method::POST,
            "/v1/projects/p/databases/(default)/documents:runQuery",
        ),
    ] {
        let resp = router_without_logging
            .clone()
            .oneshot(
                Request::builder()
                    .method(method.clone())
                    .uri(uri)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(oversized_projects_body.clone()))?,
            )
            .await?;
        expect_eq!(
            resp.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "{method} {uri}"
        );
        let ct = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        expect_that!(ct.as_str(), starts_with("application/json"));
        let err: serde_json::Value =
            serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await?)?;
        expect_eq!(err["error"]["code"], 413, "{method} {uri}");
        expect_eq!(
            err["error"]["status"],
            "RESOURCE_EXHAUSTED",
            "{method} {uri}"
        );
    }

    // Logging route uses default Axum 2 MiB body limit and returns JSON 413 / 400 on limit or
    // invalid UTF-8 errors.
    let oversized_logging_body = vec![b'a'; 2 * 1024 * 1024 + 1];
    let resp = router_with_logging
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/emulator/v1/logging/oversized-handle")
                .body(Body::from(oversized_logging_body))?,
        )
        .await?;
    expect_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let err: serde_json::Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), usize::MAX).await?)?;
    expect_eq!(err["error"]["code"], 413);
    expect_eq!(err["error"]["status"], "RESOURCE_EXHAUSTED");

    let bad_utf8_resp = router_with_logging
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/emulator/v1/logging/bad-utf8-handle")
                .body(Body::from(vec![0xFF, 0xFE]))?,
        )
        .await?;
    expect_eq!(bad_utf8_resp.status(), StatusCode::BAD_REQUEST);
    let bad_utf8_err: serde_json::Value =
        serde_json::from_slice(&to_bytes(bad_utf8_resp.into_body(), usize::MAX).await?)?;
    expect_eq!(bad_utf8_err["error"]["code"], 400);
    expect_eq!(bad_utf8_err["error"]["status"], "INVALID_ARGUMENT");

    // 6. Expected REST handler errors log at DEBUG (never ERROR) via `err(level = Level::DEBUG)`.
    let start_err_capture = router_with_logging
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/emulator/v1/logging/rest-err-level")
                .body(Body::from("emulator_http=error"))?,
        )
        .await?;
    expect_eq!(start_err_capture.status(), StatusCode::OK);

    let (status, _) = send_oneshot(
        &router_with_logging,
        Method::GET,
        "/v1/projects/p/databases/(default)/documents/missing_col/missing_doc",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_oneshot(
        &router_with_logging,
        Method::POST,
        "/v1/projects/p/databases/(default)/documents/missing_col?documentId=__reserved__",
        Some(json!({ "fields": {} })),
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);

    let stop_err_capture = router_with_logging
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/emulator/v1/logging/rest-err-level")
                .body(Body::empty())?,
        )
        .await?;
    expect_eq!(stop_err_capture.status(), StatusCode::OK);
    let captured_err_logs = String::from_utf8(
        to_bytes(stop_err_capture.into_body(), usize::MAX)
            .await?
            .to_vec(),
    )?;
    expect_eq!(captured_err_logs, "");

    // Companion capture at `emulator_http=debug` confirms `err(level = Level::DEBUG)` emits
    // the expected `error=...` event at `DEBUG` (not merely suppressing logs altogether).
    let start_debug_capture = router_with_logging
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/emulator/v1/logging/rest-debug-level")
                .body(Body::from("emulator_http=debug"))?,
        )
        .await?;
    expect_eq!(start_debug_capture.status(), StatusCode::OK);

    let (status, _) = send_oneshot(
        &router_with_logging,
        Method::GET,
        "/v1/projects/p/databases/(default)/documents/missing_col/missing_doc",
        None,
    )
    .await?;
    expect_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = send_oneshot(
        &router_with_logging,
        Method::POST,
        "/v1/projects/p/databases/(default)/documents/missing_col?documentId=__reserved__",
        Some(json!({ "fields": {} })),
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);

    let stop_debug_capture = router_with_logging
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::DELETE)
                .uri("/emulator/v1/logging/rest-debug-level")
                .body(Body::empty())?,
        )
        .await?;
    expect_eq!(stop_debug_capture.status(), StatusCode::OK);
    let captured_debug_logs = String::from_utf8(
        to_bytes(stop_debug_capture.into_body(), usize::MAX)
            .await?
            .to_vec(),
    )?;
    // Strip ANSI SGR sequences emitted by `tracing_subscriber::fmt` so `error=` matches literally.
    let plain_debug_logs = {
        let mut out = String::with_capacity(captured_debug_logs.len());
        let mut chars = captured_debug_logs.chars();
        while let Some(ch) = chars.next() {
            if ch == '\x1b' {
                for next in chars.by_ref() {
                    if next == 'm' {
                        break;
                    }
                }
            } else {
                out.push(ch);
            }
        }
        out
    };
    let debug_error_lines: Vec<&str> = plain_debug_logs
        .lines()
        .filter(|line| line.contains("DEBUG") && line.contains("error="))
        .collect();
    expect_true!(
        debug_error_lines
            .iter()
            .any(|line| line.contains("handle_get_document") && line.contains("404 (NOT_FOUND)")),
        "expected DEBUG error line from handle_get_document; got:\n{plain_debug_logs}"
    );
    expect_true!(
        debug_error_lines.iter().any(|line| {
            line.contains("handle_create_document") && line.contains("400 (INVALID_ARGUMENT)")
        }),
        "expected DEBUG error line from handle_create_document; got:\n{plain_debug_logs}"
    );

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_emulator_import_export_roundtrip_selective_and_large_payload() -> Result<()> {
    let (_proj_a, client_a, _) = spawn_server(false).await?;
    let db1_admin = "/v1/projects/p/databases/(default)";
    let db1_docs = "/v1/projects/p/databases/(default)/documents";
    let db2_admin = "/v1/projects/p/databases/empty-ent";

    // Configure DB1 as ENTERPRISE + PESSIMISTIC with all 11 storable value types, a zero-field
    // document, and a subcollection under a non-existent phantom parent.
    let res = client_a
        .patch(db1_admin)
        .json(&json!({
            "databaseEdition": "ENTERPRISE",
            "concurrencyMode": "PESSIMISTIC",
        }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);

    let res = client_a
        .post(format!("{db1_docs}/types?documentId=all"))
        .json(&json!({
            "fields": {
                "nullField": { "nullValue": null },
                "boolField": { "booleanValue": true },
                "maxInt": { "integerValue": "9223372036854775807" },
                "minInt": { "integerValue": "-9223372036854775808" },
                "negZero": { "doubleValue": -0.0 },
                "nanFloat": { "doubleValue": "NaN" },
                "infFloat": { "doubleValue": "Infinity" },
                "negInfFloat": { "doubleValue": "-Infinity" },
                "tsField": { "timestampValue": "2026-11-10T15:30:45.123456789Z" },
                "strField": { "stringValue": "hello" },
                "bytesField": { "bytesValue": "AAECAw==" },
                "refField": { "referenceValue": "projects/p/databases/(default)/documents/users/alice" },
                "geoField": { "geoPointValue": { "latitude": 52.3676, "longitude": 4.9041 } },
                "arrField": {
                    "arrayValue": {
                        "values": [{ "integerValue": "42" }, { "stringValue": "nested" }]
                    }
                },
                "mapField": {
                    "mapValue": {
                        "fields": {
                            "nested": { "stringValue": "ok" },
                            "count": { "integerValue": "7" }
                        }
                    }
                },
                "vectorField": {
                    "mapValue": {
                        "fields": {
                            "__type__": { "stringValue": "__vector__" },
                            "value": {
                                "arrayValue": {
                                    "values": [{ "doubleValue": -0.0 }, { "doubleValue": 1.25 }]
                                }
                            }
                        }
                    }
                }
            }
        }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);

    let res = client_a
        .post(format!("{db1_docs}/flags?documentId=ready"))
        .json(&json!({ "fields": {} }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);

    let res = client_a
        .post(format!("{db1_docs}/rooms/r1/messages?documentId=m1"))
        .json(&json!({ "fields": { "text": { "stringValue": "phantom" } } }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);

    // Configure DB2 as empty ENTERPRISE + OPTIMISTIC.
    let res = client_a
        .patch(db2_admin)
        .json(&json!({ "databaseEdition": "ENTERPRISE" }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);

    let exported = client_a.get("/emulator/v1/export").send().await?;
    expect_eq!(exported.status(), StatusCode::OK);
    let snap_bytes = exported.bytes().await?;

    // 1. Fresh emulator import verifies lossless round-trip and `replaced: false`.
    let (_proj_b, client_b, _) = spawn_server(false).await?;
    let import_res = client_b
        .post("/emulator/v1/import")
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("APPLICATION/OCTET-STREAM; charset=binary"),
        )
        .bytes_body(snap_bytes.clone())
        .send()
        .await?;
    expect_eq!(import_res.status(), StatusCode::OK);
    let summary: serde_json::Value = import_res.json().await?;
    expect_eq!(
        summary,
        json!({
            "databases": [
                {
                    "name": "projects/p/databases/(default)/documents",
                    "projectId": "p",
                    "databaseId": "(default)",
                    "databaseEdition": "ENTERPRISE",
                    "concurrencyMode": "PESSIMISTIC",
                    "documentCount": 3,
                    "replaced": false,
                },
                {
                    "name": "projects/p/databases/empty-ent/documents",
                    "projectId": "p",
                    "databaseId": "empty-ent",
                    "databaseEdition": "ENTERPRISE",
                    "concurrencyMode": "OPTIMISTIC",
                    "documentCount": 0,
                    "replaced": false,
                },
            ],
            "totalDatabases": 2,
            "totalDocuments": 3,
            "importId": 1,
        })
    );

    let db1_meta: serde_json::Value = client_b.get(db1_admin).send().await?.json().await?;
    expect_eq!(db1_meta["databaseEdition"], "ENTERPRISE");
    expect_eq!(db1_meta["concurrencyMode"], "PESSIMISTIC");

    let db2_meta: serde_json::Value = client_b.get(db2_admin).send().await?.json().await?;
    expect_eq!(db2_meta["databaseEdition"], "ENTERPRISE");
    expect_eq!(db2_meta["concurrencyMode"], "OPTIMISTIC");

    let all_doc_res = client_b.get(format!("{db1_docs}/types/all")).send().await?;
    expect_eq!(all_doc_res.status(), StatusCode::OK);
    let all_doc_text = all_doc_res.text().await?;
    expect_that!(all_doc_text, contains_substring("-0.0"));
    let all_doc: serde_json::Value = serde_json::from_str(&all_doc_text)?;
    expect_eq!(
        all_doc["fields"]["maxInt"]["integerValue"],
        "9223372036854775807"
    );
    expect_eq!(
        all_doc["fields"]["minInt"]["integerValue"],
        "-9223372036854775808"
    );
    expect_eq!(all_doc["fields"]["nanFloat"]["doubleValue"], "NaN");
    expect_eq!(all_doc["fields"]["infFloat"]["doubleValue"], "Infinity");
    expect_eq!(all_doc["fields"]["negInfFloat"]["doubleValue"], "-Infinity");
    expect_eq!(all_doc["fields"]["bytesField"]["bytesValue"], "AAECAw==");
    expect_eq!(
        all_doc["fields"]["tsField"]["timestampValue"],
        "2026-11-10T15:30:45.123456789Z"
    );
    expect_eq!(
        all_doc["fields"]["mapField"]["mapValue"]["fields"]["nested"]["stringValue"],
        "ok"
    );
    expect_eq!(
        all_doc["fields"]["mapField"]["mapValue"]["fields"]["count"]["integerValue"],
        "7"
    );
    expect_eq!(
        all_doc["fields"]["vectorField"]["mapValue"]["fields"]["__type__"]["stringValue"],
        "__vector__"
    );

    let ready_doc_res = client_b
        .get(format!("{db1_docs}/flags/ready"))
        .send()
        .await?;
    expect_eq!(ready_doc_res.status(), StatusCode::OK);
    let ready_doc: serde_json::Value = ready_doc_res.json().await?;
    expect_eq!(
        ready_doc
            .get("fields")
            .and_then(|f| f.as_object())
            .map_or(0, serde_json::Map::len),
        0
    );

    let phantom_get = client_b.get(format!("{db1_docs}/rooms/r1")).send().await?;
    expect_eq!(phantom_get.status(), StatusCode::NOT_FOUND);
    let msg_get = client_b
        .get(format!("{db1_docs}/rooms/r1/messages/m1"))
        .send()
        .await?;
    expect_eq!(msg_get.status(), StatusCode::OK);

    // 2. Mutate restored DBs, add an unrelated `scratch` DB, and re-import selectively.
    let res = client_b
        .delete(format!("{db1_docs}/flags/ready"))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);
    let res = client_b
        .patch(db1_admin)
        .json(&json!({ "databaseEdition": "STANDARD" }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);
    let res = client_b
        .post("/v1/projects/p/databases/empty-ent/documents/leaked?documentId=x1")
        .json(&json!({ "fields": { "bad": { "booleanValue": true } } }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);
    let res = client_b
        .post("/v1/projects/p/databases/scratch/documents/notes?documentId=n1")
        .json(&json!({ "fields": { "keep": { "stringValue": "yes" } } }))
        .send()
        .await?;
    expect_eq!(res.status(), StatusCode::OK);

    let selective_res = client_b
        .post("/emulator/v1/import")
        .octet_stream(snap_bytes)
        .send()
        .await?;
    expect_eq!(selective_res.status(), StatusCode::OK);
    let selective_summary: serde_json::Value = selective_res.json().await?;
    expect_eq!(selective_summary["databases"][0]["replaced"], true);
    expect_eq!(selective_summary["databases"][1]["replaced"], true);
    expect_eq!(selective_summary["importId"], 2);

    expect_eq!(
        client_b
            .get(format!("{db1_docs}/flags/ready"))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    let restored_db1: serde_json::Value = client_b.get(db1_admin).send().await?.json().await?;
    expect_eq!(restored_db1["databaseEdition"], "ENTERPRISE");
    expect_eq!(restored_db1["concurrencyMode"], "PESSIMISTIC");

    let empty_cols: serde_json::Value = client_b
        .post("/v1/projects/p/databases/empty-ent/documents:listCollectionIds")
        .json(&json!({}))
        .send()
        .await?
        .json()
        .await?;
    expect_eq!(
        empty_cols
            .get("collectionIds")
            .and_then(|c| c.as_array())
            .map_or(0, Vec::len),
        0
    );

    let scratch_doc = client_b
        .get("/v1/projects/p/databases/scratch/documents/notes/n1")
        .send()
        .await?;
    expect_eq!(scratch_doc.status(), StatusCode::OK);

    // 3. Multi-megabyte (> 2 MiB) upload succeeds because DefaultBodyLimit is disabled on /import.
    let (_proj_c, client_c, _) = spawn_server(false).await?;
    let payload_90k = "x".repeat(90 * 1024);
    for idx in 0..30 {
        let res = client_c
            .post(format!(
                "/v1/projects/big/databases/(default)/documents/blobs?documentId=b{idx}"
            ))
            .json(&json!({ "fields": { "data": { "stringValue": payload_90k } } }))
            .send()
            .await?;
        expect_eq!(res.status(), StatusCode::OK);
    }
    let big_bytes = client_c
        .get("/emulator/v1/export")
        .send()
        .await?
        .bytes()
        .await?;
    expect_pred!(big_bytes.len() > 2 * 1024 * 1024);

    let (_proj_d, client_d, _) = spawn_server(false).await?;
    let big_import = client_d
        .post("/emulator/v1/import")
        .octet_stream(big_bytes)
        .send()
        .await?;
    expect_eq!(big_import.status(), StatusCode::OK);
    let big_summary: serde_json::Value = big_import.json().await?;
    expect_eq!(big_summary["totalDatabases"], 1);
    expect_eq!(big_summary["totalDocuments"], 30);
    expect_eq!(big_summary["importId"], 1);

    // 4. Zero-database snapshot imports as a no-op while keeping live databases intact.
    let (_empty_proj, empty_client, _) = spawn_server(false).await?;
    let zero_db_bytes = empty_client
        .get("/emulator/v1/export")
        .send()
        .await?
        .bytes()
        .await?;
    let zero_import = client_d
        .post("/emulator/v1/import")
        .octet_stream(zero_db_bytes)
        .send()
        .await?;
    expect_eq!(zero_import.status(), StatusCode::OK);
    let zero_summary: serde_json::Value = zero_import.json().await?;
    expect_eq!(
        zero_summary,
        json!({ "databases": [], "totalDatabases": 0, "totalDocuments": 0 })
    );
    expect_eq!(
        client_d
            .get("/v1/projects/big/databases/(default)/documents/blobs/b0")
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    Ok(())
}

#[gtest]
#[tokio::test]
async fn rest_list_collection_ids_uses_opaque_pagination_tokens() -> Result<()> {
    let project: &'static FirestoreProject =
        Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();
    let docs_root = "/v1/projects/p/databases/(default)/documents";

    for col in ["c3", "c1", "c5", "c2", "c4"] {
        let (status, _) = send_oneshot(
            &router,
            Method::POST,
            &format!("{docs_root}/parents/doc1/{col}?documentId=d"),
            Some(json!({ "fields": {} })),
        )
        .await?;
        expect_eq!(status, StatusCode::OK);
    }

    let parent_url = format!("{docs_root}/parents/doc1:listCollectionIds");
    let (s1, p1) = send_oneshot(
        &router,
        Method::POST,
        &parent_url,
        Some(json!({ "pageSize": 2 })),
    )
    .await?;
    expect_eq!(s1, StatusCode::OK);
    expect_eq!(p1["collectionIds"], json!(["c1", "c2"]));
    let tok1 = p1["nextPageToken"].as_str().unwrap_or("");
    assert!(!tok1.is_empty());
    assert_ne!(tok1, "c2");

    let (s2, p2) = send_oneshot(
        &router,
        Method::POST,
        &parent_url,
        Some(json!({ "pageSize": 2, "pageToken": tok1 })),
    )
    .await?;
    expect_eq!(s2, StatusCode::OK);
    expect_eq!(p2["collectionIds"], json!(["c3", "c4"]));
    let tok2 = p2["nextPageToken"].as_str().unwrap_or("");
    assert!(!tok2.is_empty());

    let (s3, p3) = send_oneshot(
        &router,
        Method::POST,
        &parent_url,
        Some(json!({ "pageSize": 2, "pageToken": tok2 })),
    )
    .await?;
    expect_eq!(s3, StatusCode::OK);
    expect_eq!(p3["collectionIds"], json!(["c5"]));
    expect_eq!(
        p3.get("nextPageToken")
            .and_then(|v| v.as_str())
            .unwrap_or(""),
        ""
    );

    // Exact fit pageSize == total omits nextPageToken
    let (s_exact, exact) = send_oneshot(
        &router,
        Method::POST,
        &parent_url,
        Some(json!({ "pageSize": 5 })),
    )
    .await?;
    expect_eq!(s_exact, StatusCode::OK);
    expect_eq!(
        exact["collectionIds"],
        json!(["c1", "c2", "c3", "c4", "c5"])
    );
    expect_eq!(
        exact
            .get("nextPageToken")
            .and_then(|v| v.as_str())
            .unwrap_or(""),
        ""
    );

    // Raw-string / malformed pageToken and negative pageSize -> 400 INVALID_ARGUMENT
    for body in [
        json!({ "pageToken": "c2" }),
        json!({ "pageToken": "not-a-valid-token" }),
        json!({ "pageSize": -1 }),
    ] {
        let (st, err) = send_oneshot(&router, Method::POST, &parent_url, Some(body)).await?;
        expect_eq!(st, StatusCode::BAD_REQUEST);
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");
    }

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_firestore_v1_rest_run_aggregation_query_execution_and_editions() -> Result<()> {
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();
    let docs_root = "/v1/projects/p/databases/(default)/documents";
    let root_agg_url = format!("{docs_root}:runAggregationQuery");
    let doc_parent_url = format!("{docs_root}/orgs/acme:runAggregationQuery");

    // Seed root collection documents for SUM/AVG/COUNT + readTime MVCC snapshots.
    let (status, _) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/orders?documentId=o1"),
        Some(json!({ "fields": { "amount": { "integerValue": "10" }, "paid": { "booleanValue": true } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    let (status, s2) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/orders?documentId=o2"),
        Some(json!({ "fields": { "amount": { "integerValue": "20" }, "paid": { "booleanValue": true } } })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    let t1 = s2["updateTime"].as_str().unwrap().to_string();

    // Mutate after `t1`: add a third paid double-valued document and an unpaid document.
    for (id, amount, paid) in [
        ("o3", json!({ "doubleValue": 15.0 }), true),
        ("o4", json!({ "integerValue": "99" }), false),
    ] {
        let (status, _) = send_oneshot(
            &router,
            Method::POST,
            &format!("{docs_root}/orders?documentId={id}"),
            Some(json!({
                "fields": { "amount": amount, "paid": { "booleanValue": paid } }
            })),
        )
        .await?;
        expect_eq!(status, StatusCode::OK);
    }

    // Seed document-parent subcollection under `orgs/acme/projects`.
    for (id, pts) in [("p1", "4"), ("p2", "6")] {
        let (status, _) = send_oneshot(
            &router,
            Method::POST,
            &format!("{docs_root}/orgs/acme/projects?documentId={id}"),
            Some(json!({ "fields": { "points": { "integerValue": pts } } })),
        )
        .await?;
        expect_eq!(status, StatusCode::OK);
    }

    // 1. Standard Edition: COUNT, COUNT.upTo (string + int + 0), SUM, AVG, mixed sequential
    //    auto-aliases (`field_1`, `field_2`), valid `query.select` ignored, and matching `parent`.
    let (status, std_res) = send_oneshot(
        &router,
        Method::POST,
        &root_agg_url,
        Some(json!({
            "parent": "projects/p/databases/(default)/documents",
            "structuredAggregationQuery": {
                "structuredQuery": {
                    "select": { "fields": [{ "fieldPath": "unrelated" }] },
                    "from": [{ "collectionId": "orders" }],
                    "where": {
                        "fieldFilter": {
                            "field": { "fieldPath": "paid" },
                            "op": "EQUAL",
                            "value": { "booleanValue": true }
                        }
                    }
                },
                "aggregations": [
                    { "count": {}, "alias": "total" },
                    { "count": { "upTo": "2" } },
                    { "count": { "upTo": 0 }, "alias": "zero_cap" },
                    { "sum": { "field": { "fieldPath": "amount" } }, "alias": "revenue" },
                    { "avg": { "field": { "fieldPath": "amount" } } }
                ]
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    let rows = std_res.as_array().unwrap();
    expect_eq!(rows.len(), 1);
    expect_that!(rows[0].get("readTime"), some(anything()));
    expect_eq!(
        rows[0]["result"]["aggregateFields"],
        json!({
            "total": { "integerValue": "3" },
            "field_1": { "integerValue": "2" },
            "zero_cap": { "integerValue": "0" },
            "revenue": { "doubleValue": 45.0 },
            "field_2": { "doubleValue": 15.0 }
        })
    );

    // Integer upTo cap + empty `select: { fields: [] }` + canonical camelCase `null` envelope
    // fields.
    let (status, int_cap_res) = send_oneshot(
        &router,
        Method::POST,
        &root_agg_url,
        Some(json!({
            "parent": null,
            "readTime": null,
            "transaction": null,
            "newTransaction": null,
            "explainOptions": null,
            "requestOptions": null,
            "structuredAggregationQuery": {
                "structuredQuery": {
                    "select": { "fields": [] },
                    "from": [{ "collectionId": "orders" }],
                    "findNearest": null
                },
                "aggregations": [
                    { "count": { "upTo": 2 }, "alias": "capped" }
                ]
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        int_cap_res[0]["result"]["aggregateFields"],
        json!({ "capped": { "integerValue": "2" } })
    );

    // 2. Document-parent `:runAggregationQuery` (with matching `req.parent`).
    let (status, doc_parent_res) = send_oneshot(
        &router,
        Method::POST,
        &doc_parent_url,
        Some(json!({
            "parent": "projects/p/databases/(default)/documents/orgs/acme",
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "projects" }] },
                "aggregations": [
                    { "count": {}, "alias": "n" },
                    { "sum": { "field": { "fieldPath": "points" } }, "alias": "sum_pts" },
                    { "avg": { "field": { "fieldPath": "points" } }, "alias": "avg_pts" }
                ]
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        doc_parent_res[0]["result"]["aggregateFields"],
        json!({
            "n": { "integerValue": "2" },
            "sum_pts": { "integerValue": "10" },
            "avg_pts": { "doubleValue": 5.0 }
        })
    );

    // 3. `readTime` MVCC snapshot aggregation sees pre-`o3`/`o4` state (`10 + 20 = 30`).
    let (status, snap_res) = send_oneshot(
        &router,
        Method::POST,
        &root_agg_url,
        Some(json!({
            "readTime": t1,
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "orders" }] },
                "aggregations": [
                    { "count": {}, "alias": "n" },
                    { "sum": { "field": { "fieldPath": "amount" } }, "alias": "sum_amt" },
                    { "avg": { "field": { "fieldPath": "amount" } }, "alias": "avg_amt" }
                ]
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(snap_res[0]["readTime"], t1);
    expect_eq!(
        snap_res[0]["result"]["aggregateFields"],
        json!({
            "n": { "integerValue": "2" },
            "sum_amt": { "integerValue": "30" },
            "avg_amt": { "doubleValue": 15.0 }
        })
    );

    // 4. Standard empty `SUM` returns `"0"`, whereas Enterprise empty `SUM` returns `null`.
    let empty_query = json!({
        "structuredAggregationQuery": {
            "structuredQuery": { "from": [{ "collectionId": "empty_col" }] },
            "aggregations": [
                { "count": {}, "alias": "n" },
                { "sum": { "field": { "fieldPath": "amount" } }, "alias": "s" },
                { "avg": { "field": { "fieldPath": "amount" } }, "alias": "a" }
            ]
        }
    });
    let (status, std_empty) = send_oneshot(
        &router,
        Method::POST,
        &root_agg_url,
        Some(empty_query.clone()),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        std_empty[0]["result"]["aggregateFields"],
        json!({
            "n": { "integerValue": "0" },
            "s": { "integerValue": "0" },
            "a": { "nullValue": null }
        })
    );

    // Switch to Enterprise Edition via Admin PATCH.
    let (status, _) = send_oneshot(
        &router,
        Method::PATCH,
        "/v1/projects/p/databases/(default)",
        Some(json!({ "databaseEdition": "ENTERPRISE" })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);

    let (status, ent_empty) =
        send_oneshot(&router, Method::POST, &root_agg_url, Some(empty_query)).await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        ent_empty[0]["result"]["aggregateFields"],
        json!({
            "n": { "integerValue": "0" },
            "s": { "nullValue": null },
            "a": { "nullValue": null }
        })
    );

    // 5. Enterprise Edition: up to 64 aggregations, `upTo: null` allowed, reserved `__...__`
    //    aliases allowed, and SUM/AVG targeting `__name__` / `a.__name__` succeed with `null`.
    let mut sixty_four_aggs: Vec<serde_json::Value> = (0..64)
        .map(|i| json!({ "count": { "upTo": null }, "alias": format!("c_{i}") }))
        .collect();
    let (status, ent_64) = send_oneshot(
        &router,
        Method::POST,
        &root_agg_url,
        Some(json!({
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "orders" }] },
                "aggregations": sixty_four_aggs
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        ent_64[0]["result"]["aggregateFields"]
            .as_object()
            .unwrap()
            .len(),
        64
    );

    // Add one more to make 65 -> 400 INVALID_ARGUMENT on Enterprise.
    sixty_four_aggs.push(json!({ "count": {}, "alias": "c_64" }));
    let (status, ent_65) = send_oneshot(
        &router,
        Method::POST,
        &root_agg_url,
        Some(json!({
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "orders" }] },
                "aggregations": sixty_four_aggs
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);
    expect_eq!(ent_65["error"]["status"], "INVALID_ARGUMENT");

    let (status, ent_reserved) = send_oneshot(
        &router,
        Method::POST,
        &root_agg_url,
        Some(json!({
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "orders" }] },
                "aggregations": [
                    { "count": {}, "alias": "__name__" },
                    { "count": {}, "alias": "__custom__" },
                    { "sum": { "field": { "fieldPath": "__name__" } }, "alias": "sum_name" },
                    { "avg": { "field": { "fieldPath": "a.__name__" } }, "alias": "avg_nested_name" }
                ]
            }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(
        ent_reserved[0]["result"]["aggregateFields"],
        json!({
            "__custom__": { "integerValue": "4" },
            "__name__": { "integerValue": "4" },
            "avg_nested_name": { "nullValue": null },
            "sum_name": { "nullValue": null }
        })
    );

    // Enterprise rejects `Count.upTo` (including 0, 1, "2", -1) with 400 INVALID_ARGUMENT.
    for up_to in [json!(0), json!(1), json!("2"), json!(-1)] {
        let (status, err) = send_oneshot(
            &router,
            Method::POST,
            &root_agg_url,
            Some(json!({
                "structuredAggregationQuery": {
                    "structuredQuery": { "from": [{ "collectionId": "orders" }] },
                    "aggregations": [{ "count": { "upTo": up_to }, "alias": "c" }]
                }
            })),
        )
        .await?;
        expect_eq!(status, StatusCode::BAD_REQUEST);
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");
    }

    // 6. Proto3 JSON `"NaN"`, `"Infinity"`, and `"-Infinity"` `doubleValue` serialization from
    //    `SUM` / `AVG` over `:runAggregationQuery`.
    for (col, doc_id, val) in [
        ("nf_nan", "d1", json!("NaN")),
        ("nf_inf", "d1", json!("Infinity")),
        ("nf_neginf", "d1", json!("-Infinity")),
    ] {
        let (status, _) = send_oneshot(
            &router,
            Method::POST,
            &format!("{docs_root}/{col}?documentId={doc_id}"),
            Some(json!({ "fields": { "v": { "doubleValue": val } } })),
        )
        .await?;
        expect_eq!(status, StatusCode::OK);
    }
    for (col, expected_wire) in [
        ("nf_nan", "NaN"),
        ("nf_inf", "Infinity"),
        ("nf_neginf", "-Infinity"),
    ] {
        let (status, nf_res) = send_oneshot(
            &router,
            Method::POST,
            &root_agg_url,
            Some(json!({
                "structuredAggregationQuery": {
                    "structuredQuery": { "from": [{ "collectionId": col }] },
                    "aggregations": [
                        { "sum": { "field": { "fieldPath": "v" } }, "alias": "s" },
                        { "avg": { "field": { "fieldPath": "v" } }, "alias": "a" }
                    ]
                }
            })),
        )
        .await?;
        expect_eq!(status, StatusCode::OK, "col={col}");
        expect_eq!(
            nf_res[0]["result"]["aggregateFields"],
            json!({
                "s": { "doubleValue": expected_wire },
                "a": { "doubleValue": expected_wire }
            }),
            "col={col}"
        );
    }

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_emulator_import_error_matrix_and_live_state_isolation() -> Result<()> {
    let (_project, client, _) = spawn_server(false).await?;
    let doc_url = "/v1/projects/p/databases/(default)/documents/keep/doc1";

    let seed = client
        .patch(doc_url)
        .json(&json!({ "fields": { "v": { "integerValue": "1" } } }))
        .send()
        .await?;
    expect_eq!(seed.status(), StatusCode::OK);

    let valid_snap = client
        .get("/emulator/v1/export")
        .send()
        .await?
        .bytes()
        .await?;

    // Empty 0-doc single-database snapshot for duplicate-database error check.
    let (_empty_db_proj, empty_db_client, _) = spawn_server(false).await?;
    expect_eq!(
        empty_db_client
            .get("/v1/projects/p/databases/only")
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    let single_empty_snap = empty_db_client
        .get("/emulator/v1/export")
        .send()
        .await?
        .bytes()
        .await?;

    // 1. 415 Unsupported Media Type matrix (missing, multiple, non-UTF-8, CORS-safelisted, JSON).
    let missing_ct = client
        .post("/emulator/v1/import")
        .header(header::HOST, HeaderValue::from_static("devbox.local:9999"))
        .bytes_body(valid_snap.clone())
        .send()
        .await?;
    expect_eq!(missing_ct.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let missing_err: serde_json::Value = missing_ct.json().await?;
    expect_eq!(missing_err["error"]["code"], 415);
    expect_eq!(missing_err["error"]["status"], "INVALID_ARGUMENT");
    expect_that!(
        missing_err["error"]["message"].as_str().unwrap(),
        all!(
            contains_substring("'<missing>'"),
            contains_substring("http://devbox.local:9999/emulator/v1/import"),
            contains_substring("-H \"Content-Type: application/octet-stream\""),
        )
    );

    let dup_ct = client
        .post("/emulator/v1/import")
        .append_header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        )
        .append_header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        )
        .bytes_body(valid_snap.clone())
        .send()
        .await?;
    expect_eq!(dup_ct.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let dup_err: serde_json::Value = dup_ct.json().await?;
    expect_that!(
        dup_err["error"]["message"].as_str().unwrap(),
        all!(
            contains_substring("'<multiple>'"),
            contains_substring("http://127.0.0.1:8080/emulator/v1/import"),
        )
    );

    let non_utf8_ct = client
        .post("/emulator/v1/import")
        .header(header::CONTENT_TYPE, HeaderValue::from_bytes(b"\xff\xfe")?)
        .header(header::HOST, HeaderValue::from_static("   "))
        .bytes_body(valid_snap.clone())
        .send()
        .await?;
    expect_eq!(non_utf8_ct.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    let non_utf8_err: serde_json::Value = non_utf8_ct.json().await?;
    expect_that!(
        non_utf8_err["error"]["message"].as_str().unwrap(),
        all!(
            contains_substring("'<non-utf8>'"),
            contains_substring("http://127.0.0.1:8080/emulator/v1/import"),
        )
    );

    for bad_ct in [
        "text/plain",
        "application/x-www-form-urlencoded",
        "multipart/form-data; boundary=abc",
        "application/json",
    ] {
        let res = client
            .post("http://h2-authority:7777/emulator/v1/import")
            .header(header::CONTENT_TYPE, HeaderValue::from_static(bad_ct))
            .bytes_body(valid_snap.clone())
            .send()
            .await?;
        expect_eq!(res.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE, "{bad_ct}");
        let err: serde_json::Value = res.json().await?;
        expect_eq!(err["error"]["code"], 415);
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");
        expect_that!(
            err["error"]["message"].as_str().unwrap(),
            all!(
                contains_substring(format!("'{bad_ct}'")),
                contains_substring("http://h2-authority:7777/emulator/v1/import"),
            )
        );
    }

    // 2. 400 Bad Request matrix (query string, corrupt magic, truncated, bad CRC, wrong major,
    //    duplicate database, trailing bytes, abrupt body stream error).
    let query_reject = client
        .post("/emulator/v1/import?database=projects/p/databases/(default)")
        .octet_stream(valid_snap.clone())
        .send()
        .await?;
    expect_eq!(query_reject.status(), StatusCode::BAD_REQUEST);
    let query_err: serde_json::Value = query_reject.json().await?;
    expect_eq!(query_err["error"]["code"], 400);
    expect_eq!(query_err["error"]["status"], "INVALID_ARGUMENT");
    expect_eq!(
        query_err["error"]["message"],
        "Snapshot import does not accept query parameters (POST the .fsemu body directly; all \
         databases in the snapshot are imported)."
    );

    let mut wrong_major = valid_snap.to_vec();
    wrong_major[SNAPSHOT_MAGIC.len()..SNAPSHOT_FILE_HEADER_LEN]
        .copy_from_slice(&(FORMAT_MAJOR + 1).to_le_bytes());

    let mut bad_crc = valid_snap.to_vec();
    let crc_idx = bad_crc.len() - SNAPSHOT_TRAILER_LEN;
    bad_crc[crc_idx] ^= 0x01;

    let mut bad_magic = Vec::with_capacity(SNAPSHOT_FILE_HEADER_LEN);
    bad_magic.extend_from_slice(b"BADMAGIC");
    bad_magic.extend_from_slice(&FORMAT_MAJOR.to_le_bytes());

    let mut trailing = valid_snap.to_vec();
    trailing.extend_from_slice(b"trailing");

    let dup_db = duplicate_first_database_frame(&single_empty_snap);
    let dup_doc = duplicate_first_document_frame(&valid_snap);

    for (label, bad_bytes) in [
        ("bad_magic", bad_magic),
        ("truncated_mid", valid_snap[..valid_snap.len() / 2].to_vec()),
        (
            "truncated_trailer",
            valid_snap[..valid_snap.len() - 2].to_vec(),
        ),
        ("wrong_major", wrong_major),
        ("bad_crc", bad_crc),
        ("trailing_bytes", trailing),
        ("duplicate_db", dup_db),
        ("duplicate_doc", dup_doc),
    ] {
        let res = client
            .post("/emulator/v1/import")
            .octet_stream(bad_bytes)
            .send()
            .await?;
        expect_eq!(res.status(), StatusCode::BAD_REQUEST, "{label}");
        let err: serde_json::Value = res.json().await?;
        expect_eq!(err["error"]["code"], 400, "{label}");
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT", "{label}");
    }

    let broken_stream = tokio_stream::iter([
        Ok(Bytes::copy_from_slice(
            &valid_snap[..SNAPSHOT_FILE_HEADER_LEN],
        )),
        Err(std::io::Error::other("simulated disconnect")),
    ]);
    let stream_err_res = client
        .post("/emulator/v1/import")
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/octet-stream"),
        )
        .stream(broken_stream)
        .send()
        .await?;
    expect_eq!(stream_err_res.status(), StatusCode::BAD_REQUEST);
    let stream_err: serde_json::Value = stream_err_res.json().await?;
    expect_eq!(stream_err["error"]["code"], 400);
    expect_eq!(stream_err["error"]["status"], "INVALID_ARGUMENT");

    // 3. 413 Payload Too Large when a single frame prefix exceeds MAX_FRAME_BYTES (64 MiB).
    let mut oversized_frame =
        Vec::with_capacity(SNAPSHOT_FILE_HEADER_LEN + SNAPSHOT_FRAME_PREFIX_LEN);
    oversized_frame.extend_from_slice(&SNAPSHOT_MAGIC);
    oversized_frame.extend_from_slice(&FORMAT_MAJOR.to_le_bytes());
    oversized_frame.push(0x01);
    oversized_frame.extend_from_slice(&((MAX_FRAME_BYTES as u32) + 1).to_le_bytes());

    let too_large = client
        .post("/emulator/v1/import")
        .octet_stream(oversized_frame)
        .send()
        .await?;
    expect_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let too_large_err: serde_json::Value = too_large.json().await?;
    expect_eq!(too_large_err["error"]["code"], 413);
    expect_eq!(too_large_err["error"]["status"], "RESOURCE_EXHAUSTED");

    // Live database state must remain untouched after every rejected import.
    let live_doc: serde_json::Value = client.get(doc_url).send().await?.json().await?;
    expect_eq!(live_doc["fields"]["v"]["integerValue"], "1");

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_firestore_v1_rest_run_aggregation_query_validation_errors_and_501_405() -> Result<()>
{
    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig::default())));
    let router = RouterBuilder::new(project).build();
    let docs_root = "/v1/projects/p/databases/(default)/documents";
    let root_agg_url = format!("{docs_root}:runAggregationQuery");
    let doc_agg_url = format!("{docs_root}/orgs/acme:runAggregationQuery");
    let root_query_url = format!("{docs_root}:runQuery");
    let doc_query_url = format!("{docs_root}/orgs/acme:runQuery");

    let valid_sq = json!({ "from": [{ "collectionId": "items" }] });
    let valid_saq = json!({
        "structuredQuery": valid_sq,
        "aggregations": [{ "count": {}, "alias": "c" }]
    });

    // 1. Standard Edition validation rejections -> 400 INVALID_ARGUMENT.
    let too_many_std: Vec<serde_json::Value> = (0..6)
        .map(|i| json!({ "count": {}, "alias": format!("c{i}") }))
        .collect();
    let over_1500_alias = "a".repeat(1_501);
    for bad_payload in [
        // Missing / null envelopes
        json!({}),
        json!({ "structuredAggregationQuery": null }),
        json!({ "structuredAggregationQuery": { "aggregations": [{ "count": {} }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": null, "aggregations": [{ "count": {} }] } }),
        // Body parent mismatches
        json!({ "parent": "projects/other/databases/(default)/documents", "structuredAggregationQuery": valid_saq }),
        json!({ "parent": "projects/p/databases/(default)/documents/orgs/acme", "structuredAggregationQuery": valid_saq }),
        // Empty aggregations, > 5 on Standard, missing operator
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": too_many_std } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{}] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "alias": "x" }] } }),
        // Negative Count.upTo
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": { "upTo": -1 }, "alias": "c" }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": { "upTo": "-2" }, "alias": "c" }] } }),
        // Duplicate aliases, field_1 collision, > 1500-byte alias, reserved alias on Standard
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": {}, "alias": "dup" }, { "count": {}, "alias": "dup" }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": {}, "alias": "field_1" }, { "count": {} }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": {}, "alias": over_1500_alias }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": {}, "alias": "__name__" }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": {}, "alias": "__custom__" }] } }),
        // Invalid SUM/AVG fields and __name__ on Standard
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "sum": {}, "alias": "s" }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "sum": { "field": { "fieldPath": "__name__" } }, "alias": "s" }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "avg": { "field": { "fieldPath": "a.__name__" } }, "alias": "a" }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "sum": { "field": { "fieldPath": "__custom__" } }, "alias": "s" }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "avg": { "field": { "fieldPath": "a..b" } }, "alias": "a" }] } }),
        // Invalid StructuredQuery.select paths
        json!({ "structuredAggregationQuery": { "structuredQuery": { "select": { "fields": [{ "fieldPath": "__custom__" }] }, "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": {}, "alias": "c" }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "select": { "fields": [{ "fieldPath": "a..b" }] }, "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": {}, "alias": "c" }] } }),
        // Malformed base64 transaction & conflicting consistency_selector branches
        json!({ "transaction": "not!valid!base64!", "structuredAggregationQuery": valid_saq }),
        json!({ "readTime": "2026-11-24T10:00:00Z", "transaction": "AAEC", "structuredAggregationQuery": valid_saq }),
        json!({ "readTime": "2026-11-24T10:00:00Z", "newTransaction": {}, "structuredAggregationQuery": valid_saq }),
        json!({ "transaction": "AAEC", "newTransaction": {}, "structuredAggregationQuery": valid_saq }),
        // 400 vs 501 precedence: unknown fields, mismatched parent, or missing query take 400
        json!({ "unknownField": 1, "explainOptions": {}, "structuredAggregationQuery": valid_saq }),
        json!({ "explainOptions": {}, "unknownField": 1, "structuredAggregationQuery": valid_saq }),
        json!({ "newTransaction": {}, "unknownField": 1, "structuredAggregationQuery": valid_saq }),
        json!({
            "structuredAggregationQuery": {
                "structuredQuery": { "from": [{ "collectionId": "items" }], "findNearest": {}, "unknown": 1 },
                "aggregations": [{ "count": {} }]
            }
        }),
        json!({ "parent": "projects/other/databases/(default)/documents", "explainOptions": {}, "structuredAggregationQuery": valid_saq }),
        json!({ "explainOptions": {} }),
        json!({ "newTransaction": {}, "structuredAggregationQuery": { "aggregations": [{ "count": {} }] } }),
        // Snake-case envelope / query keys rejected
        json!({ "structured_aggregation_query": valid_saq }),
        json!({ "structuredAggregationQuery": { "structured_query": { "from": [{ "collectionId": "items" }] }, "aggregations": [{ "count": {} }] } }),
        json!({ "structuredAggregationQuery": { "structuredQuery": { "from": [{ "collectionId": "items" }], "find_nearest": { "limit": 1 } }, "aggregations": [{ "count": {} }] } }),
    ] {
        let (status, err) = send_oneshot(
            &router,
            Method::POST,
            &root_agg_url,
            Some(bad_payload.clone()),
        )
        .await?;
        expect_eq!(status, StatusCode::BAD_REQUEST, "payload: {bad_payload}");
        expect_eq!(err["error"]["code"], 400, "payload: {bad_payload}");
        expect_eq!(
            err["error"]["status"],
            "INVALID_ARGUMENT",
            "payload: {bad_payload}"
        );
    }

    // Document-parent body `parent` mismatch -> 400 INVALID_ARGUMENT.
    let (status, doc_mismatch_err) = send_oneshot(
        &router,
        Method::POST,
        &doc_agg_url,
        Some(json!({
            "parent": "projects/p/databases/(default)/documents/orgs/other",
            "structuredAggregationQuery": valid_saq
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::BAD_REQUEST);
    expect_eq!(doc_mismatch_err["error"]["status"], "INVALID_ARGUMENT");

    // `:runQuery` body `parent` matching & mismatching + 400 vs 501 precedence checks.
    for (uri, body_parent) in [
        (
            root_query_url.as_str(),
            "projects/p/databases/(default)/documents",
        ),
        (
            doc_query_url.as_str(),
            "projects/p/databases/(default)/documents/orgs/acme",
        ),
    ] {
        let (status, rows) = send_oneshot(
            &router,
            Method::POST,
            uri,
            Some(json!({
                "parent": body_parent,
                "structuredQuery": valid_sq
            })),
        )
        .await?;
        expect_eq!(status, StatusCode::OK, "uri={uri}");
        expect_eq!(rows.as_array().unwrap().len(), 1);
    }
    for (uri, bad_rq_payload) in [
        (
            root_query_url.as_str(),
            json!({ "parent": "projects/other/databases/(default)/documents", "structuredQuery": valid_sq }),
        ),
        (
            root_query_url.as_str(),
            json!({ "parent": "projects/p/databases/(default)/documents/orgs/acme", "structuredQuery": valid_sq }),
        ),
        (
            doc_query_url.as_str(),
            json!({ "parent": "projects/p/databases/(default)/documents/orgs/other", "structuredQuery": valid_sq }),
        ),
        (
            doc_query_url.as_str(),
            json!({ "parent": "projects/p/databases/(default)/documents", "structuredQuery": valid_sq }),
        ),
        (
            root_query_url.as_str(),
            json!({ "readTime": "2026-11-24T10:00:00Z", "transaction": "AAEC", "structuredQuery": valid_sq }),
        ),
        (
            root_query_url.as_str(),
            json!({ "readTime": "2026-11-24T10:00:00Z", "newTransaction": {}, "structuredQuery": valid_sq }),
        ),
        (
            root_query_url.as_str(),
            json!({ "transaction": "AAEC", "newTransaction": {}, "structuredQuery": valid_sq }),
        ),
        (
            root_query_url.as_str(),
            json!({ "unknownField": 1, "explainOptions": {}, "structuredQuery": valid_sq }),
        ),
        (
            root_query_url.as_str(),
            json!({ "explainOptions": {}, "unknownField": 1, "structuredQuery": valid_sq }),
        ),
        (
            root_query_url.as_str(),
            json!({ "structuredQuery": { "from": [{ "collectionId": "items" }], "findNearest": {}, "unknown": 1 } }),
        ),
        (
            root_query_url.as_str(),
            json!({ "parent": "projects/other/databases/(default)/documents", "explainOptions": {}, "structuredQuery": valid_sq }),
        ),
        (root_query_url.as_str(), json!({ "explainOptions": {} })),
        (root_query_url.as_str(), json!({ "newTransaction": {} })),
    ] {
        let (status, err) =
            send_oneshot(&router, Method::POST, uri, Some(bad_rq_payload.clone())).await?;
        expect_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "uri={uri} payload={bad_rq_payload}"
        );
        expect_eq!(err["error"]["code"], 400);
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");
    }

    // 2. Unsupported object/transaction selectors return `501 UNIMPLEMENTED` on
    //    `:runAggregationQuery` (and shared envelope / findNearest fields on `:runQuery`).
    for (uri, payload) in [
        (
            root_agg_url.as_str(),
            json!({
                "structuredAggregationQuery": {
                    "structuredQuery": {
                        "from": [{ "collectionId": "items" }],
                        "findNearest": {}
                    },
                    "aggregations": [{ "count": {} }]
                }
            }),
        ),
        (
            root_agg_url.as_str(),
            json!({
                "structuredAggregationQuery": {
                    "structuredQuery": {
                        "from": [{ "collectionId": "items" }],
                        "findNearest": { "limit": 1 }
                    },
                    "aggregations": [{ "count": {} }]
                }
            }),
        ),
        (
            root_agg_url.as_str(),
            json!({
                "transaction": "AAEC",
                "structuredAggregationQuery": valid_saq
            }),
        ),
        (
            doc_agg_url.as_str(),
            json!({
                "transaction": "AAEC",
                "structuredAggregationQuery": valid_saq
            }),
        ),
        (
            root_agg_url.as_str(),
            json!({
                "newTransaction": {},
                "structuredAggregationQuery": valid_saq
            }),
        ),
        (
            root_agg_url.as_str(),
            json!({
                "newTransaction": { "readWrite": {} },
                "structuredAggregationQuery": valid_saq
            }),
        ),
        (
            root_agg_url.as_str(),
            json!({
                "explainOptions": {},
                "structuredAggregationQuery": valid_saq
            }),
        ),
        (
            root_agg_url.as_str(),
            json!({
                "explainOptions": { "analyze": true },
                "structuredAggregationQuery": valid_saq
            }),
        ),
        (
            root_agg_url.as_str(),
            json!({
                "requestOptions": {},
                "structuredAggregationQuery": valid_saq
            }),
        ),
        (
            root_agg_url.as_str(),
            json!({
                "requestOptions": { "requestTags": ["t1"] },
                "structuredAggregationQuery": valid_saq
            }),
        ),
        (
            root_query_url.as_str(),
            json!({
                "newTransaction": {},
                "structuredQuery": valid_sq
            }),
        ),
        (
            root_query_url.as_str(),
            json!({
                "explainOptions": {},
                "structuredQuery": valid_sq
            }),
        ),
        (
            root_query_url.as_str(),
            json!({
                "requestOptions": {},
                "structuredQuery": valid_sq
            }),
        ),
        (
            root_query_url.as_str(),
            json!({
                "structuredQuery": {
                    "from": [{ "collectionId": "items" }],
                    "findNearest": {}
                }
            }),
        ),
    ] {
        let (status, err) = send_oneshot(&router, Method::POST, uri, Some(payload.clone())).await?;
        expect_eq!(
            status,
            StatusCode::NOT_IMPLEMENTED,
            "uri={uri} payload={payload}"
        );
        expect_eq!(err["error"]["code"], 501);
        expect_eq!(err["error"]["status"], "UNIMPLEMENTED");
    }

    // `:runQuery` also accepts canonical camelCase `null` envelope & `findNearest` fields.
    let (status, rq_null_ok) = send_oneshot(
        &router,
        Method::POST,
        &root_query_url,
        Some(json!({
            "parent": null,
            "readTime": null,
            "transaction": null,
            "newTransaction": null,
            "explainOptions": null,
            "requestOptions": null,
            "structuredQuery": { "from": [{ "collectionId": "items" }], "findNearest": null }
        })),
    )
    .await?;
    expect_eq!(status, StatusCode::OK);
    expect_eq!(rq_null_ok.as_array().unwrap().len(), 1);

    // 3. Malformed non-object non-null envelope & `findNearest` values -> 400 INVALID_ARGUMENT.
    for key in ["newTransaction", "explainOptions", "requestOptions"] {
        for bad_val in [json!(123), json!("bad"), json!(true), json!([])] {
            let (status, err) = send_oneshot(
                &router,
                Method::POST,
                &root_agg_url,
                Some(json!({ key: bad_val.clone(), "structuredAggregationQuery": valid_saq })),
            )
            .await?;
            expect_eq!(status, StatusCode::BAD_REQUEST, "{key}={bad_val}");
            expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");

            let (rq_status, rq_err) = send_oneshot(
                &router,
                Method::POST,
                &root_query_url,
                Some(json!({
                    key: bad_val.clone(),
                    "structuredQuery": valid_sq
                })),
            )
            .await?;
            expect_eq!(rq_status, StatusCode::BAD_REQUEST, "rq {key}={bad_val}");
            expect_eq!(rq_err["error"]["status"], "INVALID_ARGUMENT");
        }
    }
    for bad_fn in [json!(123), json!("bad"), json!(true), json!([])] {
        let (status, err) = send_oneshot(
            &router,
            Method::POST,
            &root_agg_url,
            Some(json!({
                "structuredAggregationQuery": {
                    "structuredQuery": {
                        "from": [{ "collectionId": "items" }],
                        "findNearest": bad_fn.clone()
                    },
                    "aggregations": [{ "count": {} }]
                }
            })),
        )
        .await?;
        expect_eq!(status, StatusCode::BAD_REQUEST, "findNearest={bad_fn}");
        expect_eq!(err["error"]["status"], "INVALID_ARGUMENT");

        let (rq_status, rq_err) = send_oneshot(
            &router,
            Method::POST,
            &root_query_url,
            Some(json!({
                "structuredQuery": {
                    "from": [{ "collectionId": "items" }],
                    "findNearest": bad_fn.clone()
                }
            })),
        )
        .await?;
        expect_eq!(
            rq_status,
            StatusCode::BAD_REQUEST,
            "rq findNearest={bad_fn}"
        );
        expect_eq!(rq_err["error"]["status"], "INVALID_ARGUMENT");
    }

    // 4. `GET .../documents:runAggregationQuery` -> 405 METHOD_NOT_ALLOWED with `Allow: POST`, and
    //    collection-parent `POST .../col:runAggregationQuery` -> 404 NOT_FOUND.
    let (get_status, headers, get_bytes) =
        send_raw_oneshot(&router, Method::GET, &root_agg_url, None).await?;
    expect_eq!(get_status, StatusCode::METHOD_NOT_ALLOWED);
    expect_eq!(
        headers.get(header::ALLOW).and_then(|v| v.to_str().ok()),
        Some("POST")
    );
    let get_err: serde_json::Value = serde_json::from_slice(&get_bytes)?;
    expect_eq!(get_err["error"]["code"], 405);
    expect_eq!(get_err["error"]["status"], "METHOD_NOT_ALLOWED");

    let (col_status, col_err) = send_oneshot(
        &router,
        Method::POST,
        &format!("{docs_root}/items:runAggregationQuery"),
        Some(json!({ "structuredAggregationQuery": valid_saq })),
    )
    .await?;
    expect_eq!(col_status, StatusCode::NOT_FOUND);
    expect_eq!(col_err["error"]["status"], "NOT_FOUND");

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_emulator_import_concurrent_conflict_409() -> Result<()> {
    let (_project, client, _) = spawn_server(false).await?;
    let doc_url = "/v1/projects/p/databases/(default)/documents/items/i1";

    expect_eq!(
        client
            .patch(doc_url)
            .json(&json!({ "fields": { "v": { "integerValue": "1" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    let snap = client
        .get("/emulator/v1/export")
        .send()
        .await?
        .bytes()
        .await?;

    expect_eq!(
        client
            .patch(doc_url)
            .json(&json!({ "fields": { "v": { "integerValue": "2" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    let split_1 = snap.len() / 3;
    let split_2 = (snap.len() * 2) / 3;
    let (chunk_tx, chunk_rx) = tokio::sync::mpsc::channel::<std::io::Result<Bytes>>(1);
    chunk_tx.send(Ok(snap.slice(..split_1))).await.unwrap();

    let client_1 = client.clone();
    let first_handle = tokio::spawn(async move {
        client_1
            .post("/emulator/v1/import")
            .header(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            )
            .stream(ReceiverStream::new(chunk_rx))
            .send()
            .await
    });

    // Sending chunk 2 across a capacity-1 channel only completes once the import handler has
    // acquired `import_lock` and consumed chunk 1 inside `import_snapshot`.
    chunk_tx
        .send(Ok(snap.slice(split_1..split_2)))
        .await
        .unwrap();

    // Overlapping second import fails immediately with 409 Conflict (ABORTED).
    let conflict = client
        .post("/emulator/v1/import")
        .octet_stream(snap.clone())
        .send()
        .await?;
    expect_eq!(conflict.status(), StatusCode::CONFLICT);
    let conflict_err: serde_json::Value = conflict.json().await?;
    expect_eq!(conflict_err["error"]["code"], 409);
    expect_eq!(conflict_err["error"]["status"], "ABORTED");

    chunk_tx.send(Ok(snap.slice(split_2..))).await.unwrap();
    drop(chunk_tx);
    let first_res = first_handle.await??;
    expect_eq!(first_res.status(), StatusCode::OK);
    let first_summary: serde_json::Value = first_res.json().await?;
    expect_eq!(first_summary["databases"][0]["replaced"], true);

    let restored: serde_json::Value = client.get(doc_url).send().await?.json().await?;
    expect_eq!(restored["fields"]["v"]["integerValue"], "1");

    // Sequential import after completion succeeds cleanly.
    let followup = client
        .post("/emulator/v1/import")
        .octet_stream(snap)
        .send()
        .await?;
    expect_eq!(followup.status(), StatusCode::OK);

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_sse_events_database_replaced_and_created_on_import() -> Result<()> {
    let (_project, client, _) = spawn_server(false).await?;

    let (_empty_proj, empty_client, _) = spawn_server(false).await?;
    let empty_snap = empty_client
        .get("/emulator/v1/export")
        .send()
        .await?
        .bytes()
        .await?;

    expect_eq!(
        client
            .patch("/v1/projects/sse/databases/existing/documents/c/d1")
            .json(&json!({ "fields": { "v": { "integerValue": "1" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    expect_eq!(
        client
            .patch("/v1/projects/sse/databases/fresh/documents/c/d2")
            .json(&json!({ "fields": { "v": { "integerValue": "2" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    let snap = client
        .get("/emulator/v1/export")
        .send()
        .await?
        .bytes()
        .await?;

    // Clear `fresh` so importing `snap` replaces `existing` and creates `fresh`.
    expect_eq!(
        client
            .delete("/emulator/v1/projects/sse/databases/fresh/documents")
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    let mut sse_res = client.get("/emulator/v1/events").send().await?;
    expect_eq!(sse_res.status(), StatusCode::OK);

    // 1. First non-empty import gets importId 1 and tags both database_replaced and
    //    database_created.
    let import_res_1 = client
        .post("/emulator/v1/import")
        .octet_stream(snap.clone())
        .send()
        .await?;
    expect_eq!(import_res_1.status(), StatusCode::OK);
    let summary_1: serde_json::Value = import_res_1.json().await?;
    expect_eq!(summary_1["totalDatabases"], 2);
    let import_id_1 = summary_1["importId"]
        .as_u64()
        .expect("non-empty import should include importId");
    expect_eq!(import_id_1, 1);

    // 2. Zero-database import omits importId from ImportSummaryResponse and emits no DB events.
    let zero_import_res = client
        .post("/emulator/v1/import")
        .octet_stream(empty_snap)
        .send()
        .await?;
    expect_eq!(zero_import_res.status(), StatusCode::OK);
    let zero_summary: serde_json::Value = zero_import_res.json().await?;
    expect_true!(zero_summary.get("importId").is_none());

    // 3. Non-import lazy creation emits database_created without importId.
    expect_eq!(
        client
            .get("/v1/projects/sse/databases/lazy-created")
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    // 4. Second non-empty import gets a strictly larger monotonic importId matching SSE events.
    let import_res_2 = client
        .post("/emulator/v1/import")
        .octet_stream(snap)
        .send()
        .await?;
    expect_eq!(import_res_2.status(), StatusCode::OK);
    let summary_2: serde_json::Value = import_res_2.json().await?;
    let import_id_2 = summary_2["importId"]
        .as_u64()
        .expect("second non-empty import should include importId");
    expect_pred!(import_id_2 > import_id_1);
    expect_eq!(import_id_2, 2);

    // Emit a sentinel document change so we know all prior SSE events have flushed.
    expect_eq!(
        client
            .post("/v1/projects/sse/databases/existing/documents/c?documentId=sentinel")
            .json(&json!({ "fields": {} }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    let mut collected = String::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < deadline {
        if collected.contains("\"documents_changed\"") {
            break;
        }
        if let Ok(chunk_res) =
            tokio::time::timeout(Duration::from_millis(500), sse_res.chunk()).await
            && let Some(bytes) = chunk_res?
        {
            collected.push_str(&String::from_utf8_lossy(&bytes));
        }
    }

    let events: Vec<serde_json::Value> = collected
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .filter_map(|data| serde_json::from_str(data).ok())
        .collect();

    expect_that!(
        events,
        contains(eq(&json!({
            "type": "database_replaced",
            "database": "projects/sse/databases/existing/documents",
            "importId": import_id_1,
        })))
    );
    expect_that!(
        events,
        contains(eq(&json!({
            "type": "database_created",
            "database": "projects/sse/databases/fresh/documents",
            "importId": import_id_1,
        })))
    );
    expect_that!(
        events,
        contains(eq(&json!({
            "type": "database_created",
            "database": "projects/sse/databases/lazy-created/documents",
        })))
    );
    expect_that!(
        events,
        contains(eq(&json!({
            "type": "database_replaced",
            "database": "projects/sse/databases/existing/documents",
            "importId": import_id_2,
        })))
    );
    expect_that!(
        events,
        contains(eq(&json!({
            "type": "database_replaced",
            "database": "projects/sse/databases/fresh/documents",
            "importId": import_id_2,
        })))
    );
    expect_false!(events.iter().any(|ev| ev["type"] == "database_cleared"));

    Ok(())
}

fn assert_no_cors_headers(headers: &HeaderMap, context: &str) {
    assert!(
        headers.get(header::ACCESS_CONTROL_ALLOW_ORIGIN).is_none(),
        "{context}: unexpected Access-Control-Allow-Origin header"
    );
    for name in headers.keys() {
        assert!(
            !name.as_str().starts_with("access-control-allow-"),
            "{context}: unexpected CORS header {name}"
        );
    }
}

#[gtest]
#[tokio::test]
async fn test_emulator_export_head_headers_and_empty_body() -> Result<()> {
    let (_project, client, _) = spawn_server(false).await?;

    expect_eq!(
        client
            .post("/v1/projects/demo/databases/(default)/documents/items?documentId=d1")
            .json(&json!({ "fields": { "v": { "integerValue": "1" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    expect_eq!(
        client
            .post("/v1/projects/demo/databases/analytics/documents/items?documentId=d2")
            .json(&json!({ "fields": { "v": { "integerValue": "2" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    // 1. HEAD /emulator/v1/export (all DBs) preserves 200 and filename headers with an empty body.
    let head_all = client
        .request(Method::HEAD, "/emulator/v1/export")
        .send()
        .await?;
    expect_eq!(head_all.status(), StatusCode::OK);
    let all_filename = extract_export_filename(head_all.headers());
    expect_that!(all_filename, starts_with("firestore-emulator-snapshot-"));
    expect_true!(head_all.bytes().await?.is_empty());

    // 2. HEAD /emulator/v1/export?database=... preserves single-DB filename header and empty body.
    let head_single = client
        .request(
            Method::HEAD,
            "/emulator/v1/export?database=projects/demo/databases/(default)",
        )
        .send()
        .await?;
    expect_eq!(head_single.status(), StatusCode::OK);
    let single_filename = extract_export_filename(head_single.headers());
    expect_that!(single_filename, starts_with("demo-_default_-"));
    expect_true!(head_single.bytes().await?.is_empty());

    // 3. HEAD on unknown ?database=... returns 404 with empty body and does not lazily create it.
    let head_missing = client
        .request(
            Method::HEAD,
            "/emulator/v1/export?database=projects/demo/databases/ghost",
        )
        .send()
        .await?;
    expect_eq!(head_missing.status(), StatusCode::NOT_FOUND);
    expect_true!(head_missing.bytes().await?.is_empty());

    let db_list: Vec<String> = client.get("/emulator/v1").send().await?.json().await?;
    expect_false!(db_list.iter().any(|d| d.contains("ghost")));

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_emulator_no_cors_headers_and_options_preflight_rejection() -> Result<()> {
    let (_project, client, _) = spawn_server(false).await?;

    expect_eq!(
        client
            .post("/v1/projects/cors/databases/(default)/documents/items?documentId=d1")
            .json(&json!({ "fields": { "v": { "integerValue": "1" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    // 1. OPTIONS preflight on /emulator/v1/import is rejected with 405, Allow: POST, JSON envelope,
    //    and no access-control-allow-* headers.
    let preflight = client
        .request(Method::OPTIONS, "/emulator/v1/import")
        .header(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.example"),
        )
        .header(
            header::ACCESS_CONTROL_REQUEST_METHOD,
            HeaderValue::from_static("POST"),
        )
        .header(
            header::ACCESS_CONTROL_REQUEST_HEADERS,
            HeaderValue::from_static("content-type"),
        )
        .send()
        .await?;
    expect_eq!(preflight.status(), StatusCode::METHOD_NOT_ALLOWED);
    expect_eq!(
        preflight
            .headers()
            .get(header::ALLOW)
            .and_then(|v| v.to_str().ok()),
        Some("POST")
    );
    let preflight_ct = preflight
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    expect_that!(preflight_ct, starts_with("application/json"));
    assert_no_cors_headers(preflight.headers(), "OPTIONS /emulator/v1/import");
    let preflight_err: serde_json::Value = preflight.json().await?;
    expect_eq!(preflight_err["error"]["code"], 405);
    expect_eq!(preflight_err["error"]["status"], "METHOD_NOT_ALLOWED");

    // 2. GET /emulator/v1/export with Origin omits Access-Control-Allow-Origin and all CORS
    //    headers.
    let export_res = client
        .get("/emulator/v1/export")
        .header(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.example"),
        )
        .send()
        .await?;
    expect_eq!(export_res.status(), StatusCode::OK);
    assert_no_cors_headers(export_res.headers(), "GET /emulator/v1/export");
    let snap = export_res.bytes().await?;

    // 3. POST /emulator/v1/import with Origin omits Access-Control-Allow-Origin and all CORS
    //    headers.
    let import_res = client
        .post("/emulator/v1/import")
        .header(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.example"),
        )
        .octet_stream(snap)
        .send()
        .await?;
    expect_eq!(import_res.status(), StatusCode::OK);
    assert_no_cors_headers(import_res.headers(), "POST /emulator/v1/import");

    Ok(())
}

fn assert_compact_utc_stamp(utc: &str) {
    assert_eq!(utc.len(), 16, "utc={utc}");
    assert_eq!(utc.as_bytes()[8], b'T', "utc={utc}");
    assert_eq!(utc.as_bytes()[15], b'Z', "utc={utc}");
    assert!(
        utc.bytes()
            .enumerate()
            .all(|(i, b)| i == 8 || i == 15 || b.is_ascii_digit()),
        "utc={utc}"
    );
}

fn compact_utc_from_rfc3339(ts: &str) -> String {
    let without_frac = ts
        .split_once('.')
        .map(|(head, _)| head)
        .unwrap_or_else(|| ts.strip_suffix('Z').expect("RFC3339 timestamp ends with Z"));
    let compact: String = without_frac
        .chars()
        .filter(|ch| *ch != '-' && *ch != ':')
        .collect();
    format!("{compact}Z")
}

fn extract_usage_summary_filename(headers: &HeaderMap, context: &str) -> String {
    assert_eq!(
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/json"),
        "{context}: Content-Type"
    );
    assert_eq!(
        headers
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-cache"),
        "{context}: Cache-Control"
    );
    assert_no_cors_headers(headers, context);

    let disposition = headers
        .get(header::CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_else(|| panic!("{context}: missing Content-Disposition header"));
    let filename = disposition
        .strip_prefix("inline; filename=\"")
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or_else(|| {
            panic!("{context}: expected inline Content-Disposition filename, got {disposition}")
        });
    assert!(
        filename.ends_with(".json"),
        "{context}: filename={filename}"
    );
    let stem = filename.strip_suffix(".json").unwrap();
    let (_, utc) = stem
        .rsplit_once('-')
        .unwrap_or_else(|| panic!("{context}: expected -<UTC>.json suffix, got {filename}"));
    assert_compact_utc_stamp(utc);
    filename.to_owned()
}

const EXPECTED_GRPC_METHOD_KEYS: [&str; 18] = [
    "getDocument",
    "batchGetDocuments",
    "commit",
    "createDocument",
    "listDocuments",
    "updateDocument",
    "deleteDocument",
    "beginTransaction",
    "rollback",
    "runQuery",
    "executePipeline",
    "runAggregationQuery",
    "partitionQuery",
    "write",
    "listen",
    "listCollectionIds",
    "batchWrite",
    "other",
];

#[gtest]
#[tokio::test]
async fn test_usage_summary_get_head_empty_and_populated_and_headers() -> Result<()> {
    use emulator_database::DatabaseUsageSummary;
    use emulator_http::GrpcRpcSnapshot;

    let (_project, client, _) = spawn_server(false).await?;

    // 1. Empty emulator GET returns 200 OK, inline JSON filename synced with generatedAt, empty
    //    liveDatabases, and zeroed cumulativeSinceBoot including all 18 rpcs.grpc keys.
    let empty_get = client.get("/emulator/v1/usage-summary").send().await?;
    expect_eq!(empty_get.status(), StatusCode::OK);
    let empty_filename = extract_usage_summary_filename(empty_get.headers(), "empty GET");
    expect_that!(
        empty_filename,
        starts_with("firestore-emulator-usage-summary-")
    );
    let empty_json: serde_json::Value = empty_get.json().await?;

    let generated_at = empty_json["metadata"]["generatedAt"].as_str().unwrap();
    let expected_utc = compact_utc_from_rfc3339(generated_at);
    expect_that!(
        empty_filename,
        ends_with(format!("-{expected_utc}.json").as_str())
    );
    expect_eq!(empty_json["metadata"]["schemaVersion"], 1);
    expect_eq!(
        empty_json["metadata"]["emulatorVersion"],
        env!("CARGO_PKG_VERSION")
    );
    expect_eq!(empty_json["metadata"]["containsResourceNames"], true);
    expect_true!(empty_json["metadata"]["uptimeMs"].is_u64());
    expect_true!(empty_json["metadata"]["summaryGenerationMs"].is_u64());
    expect_eq!(
        empty_json["metadata"]["config"],
        json!({
            "defaultEnterprise": false,
            "longContentionTimeout": false,
            "writeTimeoutMs": 2000,
            "readTimeoutMs": 5000,
            "transactionIdleTimeoutMs": 60000,
            "transactionMaxLifetimeMs": 270000,
        })
    );
    expect_eq!(empty_json["liveDatabases"], json!([]));
    expect_eq!(empty_json["cumulativeSinceBoot"]["databaseClearsTotal"], 0);
    expect_eq!(empty_json["cumulativeSinceBoot"]["importsTotal"], 0);
    expect_eq!(
        empty_json["cumulativeSinceBoot"]["contention"],
        json!({
            "woundsTotal": 0,
            "timeoutsTotal": 0,
            "upgradeAbortsTotal": 0,
            "writeBatchRetriesTotal": 0,
            "optimisticWriteSkewAbortsTotal": 0,
            "expiredTransactionsTotal": 0,
        })
    );

    let grpc_obj = empty_json["cumulativeSinceBoot"]["rpcs"]["grpc"]
        .as_object()
        .expect("rpcs.grpc object");
    expect_eq!(grpc_obj.len(), EXPECTED_GRPC_METHOD_KEYS.len());
    for key in EXPECTED_GRPC_METHOD_KEYS {
        expect_eq!(
            grpc_obj.get(key),
            Some(&json!({ "ok": 0, "error": 0, "cancelled": 0, "inFlight": 0 })),
            "key={key}"
        );
    }
    let parsed_grpc: GrpcRpcSnapshot =
        serde_json::from_value(empty_json["cumulativeSinceBoot"]["rpcs"]["grpc"].clone())?;
    expect_eq!(parsed_grpc, GrpcRpcSnapshot::default());

    // 2. Empty emulator HEAD returns 200 OK with headers and an empty body.
    let empty_head = client
        .request(Method::HEAD, "/emulator/v1/usage-summary")
        .send()
        .await?;
    expect_eq!(empty_head.status(), StatusCode::OK);
    let empty_head_filename = extract_usage_summary_filename(empty_head.headers(), "empty HEAD");
    expect_that!(
        empty_head_filename,
        starts_with("firestore-emulator-usage-summary-")
    );
    expect_true!(empty_head.bytes().await?.is_empty());

    // 3. Seed two databases (including nested subcollection with concrete IDs/values) and clear a
    //    third database so cumulativeSinceBoot reflects the clear.
    expect_eq!(
        client
            .post(
                "/v1/projects/demo/databases/(default)/documents/users/alice-secret-doc-id/orders?\
                 documentId=order-secret-id",
            )
            .json(&json!({ "fields": { "note": { "stringValue": "secret-field-value" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    expect_eq!(
        client
            .post("/v1/projects/demo/databases/analytics/documents/events?documentId=ev-1")
            .json(&json!({ "fields": { "n": { "integerValue": "7" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    expect_eq!(
        client
            .post("/v1/projects/demo/databases/cleared-db/documents/tmp?documentId=t1")
            .json(&json!({ "fields": { "k": { "booleanValue": true } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    expect_eq!(
        client
            .delete("/emulator/v1/projects/demo/databases/cleared-db")
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    let populated_get = client.get("/emulator/v1/usage-summary").send().await?;
    expect_eq!(populated_get.status(), StatusCode::OK);
    let pop_filename = extract_usage_summary_filename(populated_get.headers(), "populated GET");
    expect_that!(
        pop_filename,
        starts_with("firestore-emulator-usage-summary-")
    );
    let pop_text = populated_get.text().await?;
    expect_false!(pop_text.contains("alice-secret-doc-id"));
    expect_false!(pop_text.contains("order-secret-id"));
    expect_false!(pop_text.contains("secret-field-value"));

    let pop_json: serde_json::Value = serde_json::from_str(&pop_text)?;
    let dbs: Vec<DatabaseUsageSummary> = serde_json::from_value(pop_json["liveDatabases"].clone())?;
    expect_eq!(dbs.len(), 2);
    expect_eq!(
        dbs[0].name.to_string(),
        "projects/demo/databases/(default)/documents"
    );
    expect_eq!(
        dbs[1].name.to_string(),
        "projects/demo/databases/analytics/documents"
    );
    expect_eq!(dbs[0].collections.len(), 1);
    expect_eq!(dbs[0].collections[0].path_template, "users/{doc}/orders");
    expect_eq!(dbs[0].live_documents, 1);
    expect_eq!(pop_json["cumulativeSinceBoot"]["databaseClearsTotal"], 1);

    let populated_head = client
        .request(Method::HEAD, "/emulator/v1/usage-summary")
        .send()
        .await?;
    expect_eq!(populated_head.status(), StatusCode::OK);
    let pop_head_filename =
        extract_usage_summary_filename(populated_head.headers(), "populated HEAD");
    expect_that!(
        pop_head_filename,
        starts_with("firestore-emulator-usage-summary-")
    );
    expect_true!(populated_head.bytes().await?.is_empty());

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_usage_summary_database_filtering_filenames_and_errors() -> Result<()> {
    let (_project, client, _) = spawn_server(false).await?;

    // Seed two databases plus clear a third to confirm process-wide cumulativeSinceBoot under
    // `?database=` filtering.
    expect_eq!(
        client
            .post("/v1/projects/demo/databases/(default)/documents/items?documentId=d1")
            .json(&json!({ "fields": { "v": { "integerValue": "1" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    expect_eq!(
        client
            .post("/v1/projects/demo/databases/analytics/documents/items?documentId=d2")
            .json(&json!({ "fields": { "v": { "integerValue": "2" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    expect_eq!(
        client
            .get("/v1/projects/demo/databases/temp-cleared")
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    expect_eq!(
        client
            .delete("/emulator/v1/projects/demo/databases/temp-cleared")
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    // 1. Single-database filtering (without /documents, with /documents, percent-encoded, and
    //    duplicate parameters) emits `<project>-<db>-usage-summary-<UTC>.json` on both GET & HEAD.
    for query in [
        "database=projects/demo/databases/(default)",
        "database=projects/demo/databases/(default)/documents",
        "database=projects%2Fdemo%2Fdatabases%2F(default)",
        "database=projects/demo/databases/(default)&database=projects/demo/databases/(default)",
        "database=projects/demo/databases/(default)&database=projects/demo/databases/(default)/\
         documents",
    ] {
        let uri = format!("/emulator/v1/usage-summary?{query}");
        let get_res = client.get(&uri).send().await?;
        expect_eq!(get_res.status(), StatusCode::OK, "GET {query}");
        let get_filename =
            extract_usage_summary_filename(get_res.headers(), &format!("GET {query}"));
        expect_that!(
            get_filename,
            starts_with("demo-_default_-usage-summary-"),
            "GET {query}"
        );
        let body: serde_json::Value = get_res.json().await?;
        let dbs = body["liveDatabases"].as_array().unwrap();
        expect_eq!(dbs.len(), 1, "GET {query}");
        expect_eq!(
            dbs[0]["name"],
            "projects/demo/databases/(default)/documents",
            "GET {query}"
        );
        expect_eq!(body["cumulativeSinceBoot"]["databaseClearsTotal"], 1);

        let head_res = client.request(Method::HEAD, &uri).send().await?;
        expect_eq!(head_res.status(), StatusCode::OK, "HEAD {query}");
        let head_filename =
            extract_usage_summary_filename(head_res.headers(), &format!("HEAD {query}"));
        expect_that!(
            head_filename,
            starts_with("demo-_default_-usage-summary-"),
            "HEAD {query}"
        );
        expect_true!(head_res.bytes().await?.is_empty(), "HEAD {query}");
    }

    // 2. Multi-database filtering uses generic filename on GET and HEAD and sorts liveDatabases.
    let multi_uri = "/emulator/v1/usage-summary?database=projects/demo/databases/analytics&\
                     database=projects/demo/databases/(default)";
    let multi_get = client.get(multi_uri).send().await?;
    expect_eq!(multi_get.status(), StatusCode::OK);
    let multi_filename = extract_usage_summary_filename(multi_get.headers(), "multi GET");
    expect_that!(
        multi_filename,
        starts_with("firestore-emulator-usage-summary-")
    );
    let multi_body: serde_json::Value = multi_get.json().await?;
    let multi_dbs = multi_body["liveDatabases"].as_array().unwrap();
    expect_eq!(multi_dbs.len(), 2);
    expect_eq!(
        multi_dbs[0]["name"],
        "projects/demo/databases/(default)/documents"
    );
    expect_eq!(
        multi_dbs[1]["name"],
        "projects/demo/databases/analytics/documents"
    );

    let multi_head = client.request(Method::HEAD, multi_uri).send().await?;
    expect_eq!(multi_head.status(), StatusCode::OK);
    let multi_head_filename = extract_usage_summary_filename(multi_head.headers(), "multi HEAD");
    expect_that!(
        multi_head_filename,
        starts_with("firestore-emulator-usage-summary-")
    );
    expect_true!(multi_head.bytes().await?.is_empty());

    // 3. Long project/database names sanitize to ASCII and truncate prefix at 200 bytes (<= 255).
    let long_proj = "p".repeat(150);
    let long_db = format!("{}@(", "d".repeat(148));
    let encoded_db = long_db.replace('@', "%40");
    expect_eq!(
        client
            .get(format!("/v1/projects/{long_proj}/databases/{encoded_db}"))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );
    let long_res = client
        .get(format!(
            "/emulator/v1/usage-summary?database=projects/{long_proj}/databases/{encoded_db}"
        ))
        .send()
        .await?;
    expect_eq!(long_res.status(), StatusCode::OK);
    let long_filename = extract_usage_summary_filename(long_res.headers(), "long filename");
    expect_pred!(long_filename.len() <= 255);
    let prefix = long_filename
        .split("-usage-summary-")
        .next()
        .expect("long filename contains -usage-summary-");
    expect_eq!(prefix.len(), 200);
    expect_true!(
        prefix
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    );

    // 4. Invalid/empty/unknown query parameters return 400 INVALID_ARGUMENT on GET and HEAD.
    for bad_query in [
        "database",
        "database=",
        "foo=bar",
        "databases=projects/demo/databases/(default)",
        "database=not-a-root-ref",
        "database=projects/demo/databases/(default)/documents/users",
        "database=%ZZ",
        "database=projects/demo/databases/(default)&extra=1",
    ] {
        let uri = format!("/emulator/v1/usage-summary?{bad_query}");
        let bad_get = client.get(&uri).send().await?;
        expect_eq!(bad_get.status(), StatusCode::BAD_REQUEST, "GET {bad_query}");
        let err: serde_json::Value = bad_get.json().await?;
        expect_eq!(err["error"]["code"], 400, "GET {bad_query}");
        expect_eq!(
            err["error"]["status"],
            "INVALID_ARGUMENT",
            "GET {bad_query}"
        );

        let bad_head = client.request(Method::HEAD, &uri).send().await?;
        expect_eq!(
            bad_head.status(),
            StatusCode::BAD_REQUEST,
            "HEAD {bad_query}"
        );
        expect_true!(bad_head.bytes().await?.is_empty(), "HEAD {bad_query}");
    }

    // 5. Missing explicit database returns 404 NOT_FOUND on GET and HEAD without lazy creation.
    for missing_uri in [
        "/emulator/v1/usage-summary?database=projects/demo/databases/ghost",
        "/emulator/v1/usage-summary?database=projects/demo/databases/(default)&database=projects/\
         demo/databases/ghost",
    ] {
        let missing_get = client.get(missing_uri).send().await?;
        expect_eq!(missing_get.status(), StatusCode::NOT_FOUND, "{missing_uri}");
        let missing_err: serde_json::Value = missing_get.json().await?;
        expect_eq!(missing_err["error"]["code"], 404);
        expect_eq!(missing_err["error"]["status"], "NOT_FOUND");

        let missing_head = client.request(Method::HEAD, missing_uri).send().await?;
        expect_eq!(
            missing_head.status(),
            StatusCode::NOT_FOUND,
            "HEAD {missing_uri}"
        );
        expect_true!(missing_head.bytes().await?.is_empty());
    }
    let db_list: Vec<String> = client.get("/emulator/v1").send().await?.json().await?;
    expect_false!(db_list.iter().any(|d| d.contains("ghost")));

    // 6. Unsupported methods return 405 METHOD_NOT_ALLOWED with `Allow: GET, HEAD` (never shadowed
    //    by `DELETE /emulator/v1/{*ref}`).
    for method in [
        Method::DELETE,
        Method::POST,
        Method::PUT,
        Method::PATCH,
        Method::OPTIONS,
    ] {
        let res = client
            .request(method.clone(), "/emulator/v1/usage-summary")
            .send()
            .await?;
        expect_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED, "{method}");
        expect_eq!(
            res.headers()
                .get(header::ALLOW)
                .and_then(|v| v.to_str().ok()),
            Some("GET, HEAD"),
            "{method}"
        );
        expect_eq!(
            res.headers()
                .get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-cache"),
            "{method}"
        );
        assert_no_cors_headers(
            res.headers(),
            &format!("{method} /emulator/v1/usage-summary"),
        );
        let err: serde_json::Value = res.json().await?;
        expect_eq!(err["error"]["code"], 405);
        expect_eq!(err["error"]["status"], "METHOD_NOT_ALLOWED");
        expect_eq!(
            err["error"]["message"],
            format!("Method {method} is not allowed for /emulator/v1/usage-summary")
        );
    }

    // Confirm DELETE /emulator/v1/usage-summary did not affect existing databases/documents.
    let doc_res = client
        .get("/v1/projects/demo/databases/(default)/documents/items/d1")
        .send()
        .await?;
    expect_eq!(doc_res.status(), StatusCode::OK);

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_usage_summary_grpc_snapshot_callback_and_tracing_chaining() -> Result<()> {
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    };

    use emulator_http::{GrpcRpcSnapshot, RpcOutcomeCounts};
    use emulator_tracing::DefaultTracing;

    let project = Box::leak(Box::new(FirestoreProject::new(FirestoreConfig {
        default_enterprise: true,
        long_contention_timeout: true,
        ..Default::default()
    })));
    let tracing = DefaultTracing::start();

    let counts = |base: u64| RpcOutcomeCounts {
        ok: base,
        error: base + 1,
        cancelled: base + 2,
        in_flight: base + 3,
    };
    let dynamic_commit_ok = Arc::new(AtomicU64::new(100));
    let commit_ok_for_cb_1 = Arc::clone(&dynamic_commit_ok);
    let commit_ok_for_cb_2 = Arc::clone(&dynamic_commit_ok);

    let build_snapshot = move |commit_ok: u64| GrpcRpcSnapshot {
        get_document: counts(1),
        batch_get_documents: counts(5),
        commit: RpcOutcomeCounts {
            ok: commit_ok,
            error: 2,
            cancelled: 3,
            in_flight: 4,
        },
        create_document: counts(9),
        list_documents: counts(13),
        update_document: counts(17),
        delete_document: counts(21),
        begin_transaction: counts(25),
        rollback: counts(29),
        run_query: counts(33),
        execute_pipeline: counts(37),
        run_aggregation_query: counts(41),
        partition_query: counts(45),
        write: counts(49),
        listen: counts(53),
        list_collection_ids: counts(57),
        batch_write: counts(61),
        other: counts(65),
    };

    // Test both `.with_grpc_rpc_snapshot(...).add_dynamic_tracing(...)` and reverse order.
    let router_snapshot_first = RouterBuilder::new(project)
        .with_grpc_rpc_snapshot(move || build_snapshot(commit_ok_for_cb_1.load(Ordering::Relaxed)))
        .add_dynamic_tracing(tracing)
        .build();
    let router_tracing_first = RouterBuilder::new(project)
        .add_dynamic_tracing(tracing)
        .with_grpc_rpc_snapshot(move || build_snapshot(commit_ok_for_cb_2.load(Ordering::Relaxed)))
        .build();

    for (idx, router) in [&router_snapshot_first, &router_tracing_first]
        .into_iter()
        .enumerate()
    {
        let expected_ok = 100 + u64::try_from(idx).unwrap();
        dynamic_commit_ok.store(expected_ok, Ordering::Relaxed);

        let (status, headers, bytes) =
            send_raw_oneshot(router, Method::GET, "/emulator/v1/usage-summary", None).await?;
        expect_eq!(status, StatusCode::OK);
        let _filename = extract_usage_summary_filename(&headers, "callback GET");
        let json_body: serde_json::Value = serde_json::from_slice(&bytes)?;
        expect_eq!(
            json_body["metadata"]["config"],
            json!({
                "defaultEnterprise": true,
                "longContentionTimeout": true,
                "writeTimeoutMs": 15000,
                "readTimeoutMs": 16000,
                "transactionIdleTimeoutMs": 60000,
                "transactionMaxLifetimeMs": 270000,
            })
        );

        let actual_grpc: GrpcRpcSnapshot =
            serde_json::from_value(json_body["cumulativeSinceBoot"]["rpcs"]["grpc"].clone())?;
        expect_eq!(actual_grpc, build_snapshot(expected_ok));

        // Verify dynamic tracing remains mounted after chaining.
        let handle_uri = format!("/emulator/v1/logging/usage-summary-chain-{idx}");
        let (trace_status, _, _) =
            send_raw_oneshot(router, Method::POST, &handle_uri, None).await?;
        expect_eq!(trace_status, StatusCode::OK);
        let (stop_status, _, _) =
            send_raw_oneshot(router, Method::DELETE, &handle_uri, None).await?;
        expect_eq!(stop_status, StatusCode::OK);
    }

    Ok(())
}

#[gtest]
#[tokio::test]
async fn test_usage_summary_single_flight_409_and_head_bypass() -> Result<()> {
    let (project, client, _) = spawn_server(false).await?;

    expect_eq!(
        client
            .post("/v1/projects/demo/databases/(default)/documents/items?documentId=d1")
            .json(&json!({ "fields": { "v": { "integerValue": "1" } } }))
            .send()
            .await?
            .status(),
        StatusCode::OK
    );

    let guard = project
        .try_acquire_usage_summary_permit()
        .expect("usage summary permit should initially be available");

    // 1. Overlapping GET on existing targets returns 409 Conflict (ABORTED) while permit is held,
    //    whereas missing explicit `?database=` targets still validate upfront to 404 NOT_FOUND on
    //    both HEAD and GET before permit contention.
    let conflict_res = client.get("/emulator/v1/usage-summary").send().await?;
    expect_eq!(conflict_res.status(), StatusCode::CONFLICT);
    expect_eq!(
        conflict_res
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-cache")
    );
    let conflict_err: serde_json::Value = conflict_res.json().await?;
    expect_eq!(conflict_err["error"]["code"], 409);
    expect_eq!(conflict_err["error"]["status"], "ABORTED");

    let missing_uri = "/emulator/v1/usage-summary?database=projects/demo/databases/missing";
    let missing_head = client.request(Method::HEAD, missing_uri).send().await?;
    expect_eq!(missing_head.status(), StatusCode::NOT_FOUND);
    let missing_get = client.get(missing_uri).send().await?;
    expect_eq!(missing_get.status(), StatusCode::NOT_FOUND);
    let missing_err: serde_json::Value = missing_get.json().await?;
    expect_eq!(missing_err["error"]["code"], 404);
    expect_eq!(missing_err["error"]["status"], "NOT_FOUND");

    // 2. HEAD bypasses Semaphore(1) and returns 200 OK with empty body while permit is held.
    for head_uri in [
        "/emulator/v1/usage-summary",
        "/emulator/v1/usage-summary?database=projects/demo/databases/(default)",
    ] {
        let head_res = client.request(Method::HEAD, head_uri).send().await?;
        expect_eq!(head_res.status(), StatusCode::OK, "{head_uri}");
        let _filename = extract_usage_summary_filename(head_res.headers(), head_uri);
        expect_true!(head_res.bytes().await?.is_empty(), "{head_uri}");
    }

    // 3. Releasing the permit allows subsequent GET requests to succeed.
    drop(guard);
    let ok_res = client.get("/emulator/v1/usage-summary").send().await?;
    expect_eq!(ok_res.status(), StatusCode::OK);
    let ok_json: serde_json::Value = ok_res.json().await?;
    expect_eq!(ok_json["liveDatabases"].as_array().unwrap().len(), 1);

    Ok(())
}
