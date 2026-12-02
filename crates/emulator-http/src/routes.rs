#[cfg(all(feature = "ui", debug_assertions))]
use std::path::PathBuf;
#[cfg(feature = "ui")]
use std::path::{Component, Path};

#[cfg(feature = "ui")]
use axum::extract::Path as AxumPath;
#[cfg(feature = "ui")]
use axum::routing::get;
use axum::{
    Router,
    body::Body,
    http::{HeaderValue, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::any,
};
use emulator_database::FirestoreProject;
use emulator_tracing::Tracing;
use tower_http::{set_header::SetResponseHeaderLayer, trace::TraceLayer};

use crate::{
    error::RestError,
    telemetry::{GrpcRpcSnapshot, GrpcRpcSnapshotProvider},
};

mod emulator;
mod logging;
mod projects;

#[cfg(feature = "ui")]
mod generated_ui {
    include!(concat!(env!("OUT_DIR"), "/ui_assets.rs"));
}

#[allow(clippy::declare_interior_mutable_const)]
const NO_CACHE: HeaderValue = HeaderValue::from_static("no-cache");

#[derive(Debug)]
pub struct RouterBuilder {
    project: &'static FirestoreProject,
    router: Router,
    has_dynamic_tracing: bool,
    grpc_rpc_snapshot: GrpcRpcSnapshotProvider,
}

impl RouterBuilder {
    pub fn new(project: &'static FirestoreProject) -> Self {
        Self {
            project,
            router: Router::new()
                .nest("/emulator/v1", emulator::router())
                .nest("/v1/projects", projects::router())
                .with_state(project),
            has_dynamic_tracing: false,
            grpc_rpc_snapshot: GrpcRpcSnapshotProvider::default(),
        }
    }

    pub fn with_grpc_rpc_snapshot(
        mut self,
        provider: impl Fn() -> GrpcRpcSnapshot + Send + Sync + 'static,
    ) -> Self {
        self.grpc_rpc_snapshot = GrpcRpcSnapshotProvider::new(provider);
        self
    }

    pub fn add_dynamic_tracing(self, tracing: &'static impl Tracing) -> Self {
        let Self {
            project,
            router,
            grpc_rpc_snapshot,
            ..
        } = self;
        let router = router
            .nest("/emulator/v1/logging", logging::router(tracing))
            .route(
                "/emulator/v1/logging/",
                any(logging::unmatched_logging_route),
            );
        Self {
            project,
            router,
            has_dynamic_tracing: true,
            grpc_rpc_snapshot,
        }
    }

    pub fn build(self) -> Router {
        let Self {
            project,
            mut router,
            has_dynamic_tracing,
            grpc_rpc_snapshot,
        } = self;

        router = router.merge(emulator::usage_summary_router(project, grpc_rpc_snapshot));

        if !has_dynamic_tracing {
            router = router
                .route(
                    "/emulator/v1/logging",
                    any(logging::unmounted_logging_route),
                )
                .route(
                    "/emulator/v1/logging/",
                    any(logging::unmounted_logging_route),
                )
                .route(
                    "/emulator/v1/logging/{*rest}",
                    any(logging::unmounted_logging_route),
                );
        }

        #[cfg(feature = "ui")]
        let router = router
            .route(
                "/ui/{*path}",
                get(|AxumPath(path): AxumPath<String>| async move { serve_ui_asset(&path) }),
            )
            .route(
                "/lit-html.js",
                get(|| async { serve_ui_asset("lit-html.js") }),
            );

        router
            .fallback(root_fallback)
            .layer(SetResponseHeaderLayer::overriding(
                header::CACHE_CONTROL,
                NO_CACHE,
            ))
            .layer(TraceLayer::new_for_http())
    }
}

async fn root_fallback(method: Method, uri: Uri) -> Response {
    let path = uri.path();
    let mut resp = if path == "/v1"
        || path.starts_with("/v1/")
        || path == "/emulator"
        || path.starts_with("/emulator/")
    {
        RestError::not_found_msg(format!("Unknown API endpoint: {method} {path}")).into_response()
    } else {
        #[cfg(feature = "ui")]
        {
            if path == "/ui" || path.starts_with("/ui/") {
                (StatusCode::NOT_FOUND, "UI asset not found").into_response()
            } else if matches!(method, Method::GET | Method::HEAD) {
                serve_ui_asset("index.html")
            } else {
                RestError::not_found_msg(format!("Not found: {method} {path}")).into_response()
            }
        }

        #[cfg(not(feature = "ui"))]
        {
            if matches!(method, Method::GET | Method::HEAD) {
                (StatusCode::OK, "OK").into_response()
            } else {
                RestError::not_found().into_response()
            }
        }
    };

    if method == Method::HEAD {
        *resp.body_mut() = Body::empty();
    }
    resp
}

#[cfg(feature = "ui")]
fn serve_ui_asset(rel_path: &str) -> Response {
    #[cfg(debug_assertions)]
    {
        let ui_dir = std::env::var_os("FIRESTORE_EMULATOR_UI_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("../../ui"));
        serve_ui_asset_in(rel_path, Some(&ui_dir))
    }
    #[cfg(not(debug_assertions))]
    {
        serve_ui_asset_in(rel_path, None)
    }
}

#[cfg(feature = "ui")]
fn serve_ui_asset_in(
    rel_path: &str,
    #[allow(unused_variables)] disk_ui_dir: Option<&Path>,
) -> Response {
    let trimmed = rel_path.trim_start_matches('/');
    if trimmed.is_empty()
        || trimmed.contains('\\')
        || trimmed.split('/').any(|seg| {
            seg.is_empty()
                || seg == "."
                || seg == ".."
                || seg.eq_ignore_ascii_case("tests")
                || matches!(seg.as_bytes(), [drive, b':', ..] if drive.is_ascii_alphabetic())
        })
        || !Path::new(trimmed)
            .components()
            .all(|c| matches!(c, Component::Normal(_)))
        || trimmed.ends_with(".d.ts")
        || trimmed.ends_with(".md")
    {
        return (StatusCode::NOT_FOUND, "UI asset not found").into_response();
    }

    #[cfg(debug_assertions)]
    if let Some(ui_dir) = disk_ui_dir {
        let disk_path = ui_dir.join(trimmed);
        if let Some(content_type) = mime_for_rel_path(trimmed)
            && let Ok(bytes) = std::fs::read(&disk_path)
        {
            return build_asset_response(trimmed, content_type, bytes);
        }
    }

    if let Some((_, content_type, bytes)) = generated_ui::UI_ASSETS
        .iter()
        .find(|(name, _, _)| *name == trimmed)
    {
        return build_asset_response(trimmed, content_type, bytes.to_vec());
    }

    (StatusCode::NOT_FOUND, "UI asset not found").into_response()
}

#[cfg(feature = "ui")]
fn build_asset_response(rel_path: &str, content_type: &'static str, bytes: Vec<u8>) -> Response {
    if rel_path == "index.html"
        && let Ok(html) = String::from_utf8(bytes.clone())
    {
        let version_script = format!(
            "<script>window.EMULATOR_VERSION={:?};</script>",
            env!("CARGO_PKG_VERSION")
        );
        let injected = if let Some((before, after)) = html.split_once("</head>") {
            format!("{before}{version_script}</head>{after}")
        } else {
            format!("{html}{version_script}")
        };
        return ([(header::CONTENT_TYPE, content_type)], injected).into_response();
    }
    ([(header::CONTENT_TYPE, content_type)], bytes).into_response()
}

#[cfg(all(feature = "ui", debug_assertions))]
fn mime_for_rel_path(rel_path: &str) -> Option<&'static str> {
    match Path::new(rel_path).extension()?.to_str()? {
        "html" => Some("text/html; charset=utf-8"),
        "js" => Some("text/javascript; charset=utf-8"),
        "css" => Some("text/css; charset=utf-8"),
        "svg" => Some("image/svg+xml"),
        _ => None,
    }
}

#[cfg(all(test, feature = "ui"))]
mod tests {
    use super::*;

    #[test]
    fn serve_ui_asset_rejects_backslashes() {
        for path in [
            r"components\editor.js",
            r"\app.js",
            r"..\Cargo.toml",
            r"..\..\Cargo.toml",
        ] {
            let resp = serve_ui_asset(path);
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "path: {path}");
        }
    }

    #[test]
    fn serve_ui_asset_rejects_drive_prefixes() {
        for path in [
            "C:/index.html",
            "C:index.html",
            "d:/components/editor.js",
            "sub/C:index.html",
        ] {
            let resp = serve_ui_asset(path);
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "path: {path}");
        }
    }

    #[test]
    fn serve_ui_asset_rejects_tests_directory_even_when_files_exist_on_disk() {
        use std::path::PathBuf;

        struct RemoveDirOnDrop(PathBuf);
        impl Drop for RemoveDirOnDrop {
            fn drop(&mut self) {
                drop(std::fs::remove_dir_all(&self.0));
            }
        }

        let dir = Path::new(env!("OUT_DIR"))
            .join(format!("serve_ui_asset_tests_dir_{}", std::process::id()));
        let _cleanup = RemoveDirOnDrop(dir.clone());
        std::fs::create_dir_all(dir.join("tests")).unwrap();
        std::fs::create_dir_all(dir.join("nested/tests")).unwrap();
        std::fs::write(dir.join("ok.js"), b"export const ok = 1;").unwrap();
        std::fs::write(dir.join("tests/foo.js"), b"export const secret = 1;").unwrap();
        std::fs::write(
            dir.join("tests/a11y-and-modals.test.mjs"),
            b"export const test = 1;",
        )
        .unwrap();
        std::fs::write(dir.join("nested/tests/bar.js"), b"export const nested = 1;").unwrap();

        #[cfg(debug_assertions)]
        assert_eq!(
            serve_ui_asset_in("ok.js", Some(&dir)).status(),
            StatusCode::OK
        );

        for blocked in [
            "tests/foo.js",
            "/tests/foo.js",
            "Tests/foo.js",
            "TESTS/foo.js",
            "tests/a11y-and-modals.test.mjs",
            "nested/tests/bar.js",
            "nested/Tests/bar.js",
        ] {
            assert_eq!(
                serve_ui_asset_in(blocked, Some(&dir)).status(),
                StatusCode::NOT_FOUND,
                "serve_ui_asset_in path: {blocked}"
            );
            assert_eq!(
                serve_ui_asset(blocked).status(),
                StatusCode::NOT_FOUND,
                "serve_ui_asset path: {blocked}"
            );
        }
    }
}
