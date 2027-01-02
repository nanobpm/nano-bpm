//! The history sink routes (#4595): HTTP around the receiving side of the
//! contract in [`nanobpmn_read_model::sink`].

use std::path::Path;
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Extension, Router};
use nano_server_storage::history_link::{
    BACKFILL_PATH, RECORDS_PATH, RESERVE_PATH, ReserveRequest, STATE_PATH, StateRequest,
    refusal_status,
};
use nanobpmn_read_model::sink::{
    self, BackfillSubmission, PartitionState, Refusal, SqliteTarget, Submission,
};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::{AppState, Work};

const FILE: &str = "history.sqlite";

pub(super) fn open(dir: &Path) -> Result<SqliteTarget, String> {
    nano_server_storage::history_archive::create_dir_all_synced(dir).map_err(|e| e.to_string())?;
    SqliteTarget::open(Some(&dir.join(FILE))).map_err(|e| e.to_string())
}

pub(super) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            STATE_PATH,
            post(|s, w, b| {
                apply(s, w, b, |t, r: StateRequest| {
                    sink::partition_state(t, r.partition)
                })
            }),
        )
        .route(
            RESERVE_PATH,
            post(|s, w, b| {
                apply(s, w, b, |t, r: ReserveRequest| {
                    sink::reserve(t, r.partition, r.writer)
                })
            }),
        )
        .route(
            RECORDS_PATH,
            post(|s, w, b| apply(s, w, b, |t, r: Submission| sink::submit(t, &r))),
        )
        .route(
            BACKFILL_PATH,
            post(|s, w, b| apply(s, w, b, |t, r: BackfillSubmission| sink::backfill(t, &r))),
        )
}

async fn apply<R: DeserializeOwned + Send + 'static>(
    State(state): State<AppState>,
    work: Option<Extension<Work>>,
    body: Bytes,
    run: fn(&SqliteTarget, R) -> Result<PartitionState, Refusal>,
) -> Response {
    let Some(target) = state.history.as_ref().map(Arc::clone) else {
        return (
            StatusCode::NOT_IMPLEMENTED,
            "this nano-exporter takes no history (set NANO_EXPORTER_HISTORY_DIR)",
        )
            .into_response();
    };
    let done = tokio::task::spawn_blocking(move || {
        // The permit is held until the write ends, also past the time limit.
        let _work = work;
        serde_json::from_slice::<R>(&body).map(|request| run(&target, request))
    })
    .await;
    match done {
        Ok(Ok(Ok(state))) => json(StatusCode::OK, &state),
        Ok(Ok(Err(refusal))) => {
            tracing::warn!("nano-exporter: history refused: {refusal}");
            let status = StatusCode::from_u16(refusal_status(&refusal))
                .unwrap_or(StatusCode::SERVICE_UNAVAILABLE);
            json(status, &refusal)
        }
        Ok(Err(e)) => (StatusCode::BAD_REQUEST, e.to_string()).into_response(),
        Err(e) => {
            tracing::error!("nano-exporter: history task failed: {e}");
            StatusCode::SERVICE_UNAVAILABLE.into_response()
        }
    }
}

fn json(status: StatusCode, body: &impl Serialize) -> Response {
    match serde_json::to_vec(body) {
        Ok(bytes) => (status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::http::Request;
    use nano_server_storage::remote_sink::EXPORTER_SECRET_HEADER;
    use nanobpmn_read_model::sink::{Cursor, Writer};
    use serde_json::{Value, json};
    use tower::ServiceExt;

    use super::*;

    fn state(history: bool) -> AppState {
        AppState {
            history: history.then(|| Arc::new(SqliteTarget::open(None).unwrap())),
            ..super::super::tests::state(4)
        }
    }

    async fn send(st: &AppState, path: &str, secret: &str, body: Value) -> (StatusCode, Value) {
        let request = Request::post(path)
            .header(EXPORTER_SECRET_HEADER, secret)
            .body(Body::from(body.to_string()))
            .unwrap();
        let response = super::super::app(st.clone(), 1 << 20)
            .oneshot(request)
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    fn batch(writer: Writer, lines: &[&str], through: Cursor) -> Value {
        serde_json::to_value(Submission {
            partition: 1,
            writer,
            from: Cursor::START,
            through,
            lines: lines.iter().map(|l| (*l).to_string()).collect(),
        })
        .unwrap()
    }

    #[tokio::test]
    async fn every_route_needs_the_secret_and_a_directory() {
        for path in [STATE_PATH, RESERVE_PATH, RECORDS_PATH, BACKFILL_PATH] {
            let (status, _) = send(&state(true), path, "wrong", json!({})).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
            let (status, _) = send(&state(false), path, "s3cret", json!({})).await;
            assert_eq!(status, StatusCode::NOT_IMPLEMENTED, "{path}");
            let (status, _) = send(&state(true), path, "s3cret", json!({})).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
        }
    }

    /// Unlike `/ingest`, a record that cannot be applied is never counted and
    /// passed over: the refusal is an error and the cursor stays.
    #[tokio::test]
    async fn a_refused_record_and_a_deposed_leader_move_nothing() {
        let st = state(true);
        let (old, new) = (Writer { epoch: 1, term: 2 }, Writer { epoch: 1, term: 3 });
        for writer in [old, new] {
            let (status, _) = send(
                &st,
                RESERVE_PATH,
                "s3cret",
                json!({"partition": 1, "writer": writer}),
            )
            .await;
            assert_eq!(status, StatusCode::OK);
        }
        let end = Cursor::new(1, 1, 1);
        let (status, refusal) =
            send(&st, RECORDS_PATH, "s3cret", batch(new, &["nonsense"], end)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(refusal["refused"], "rejected");
        let (status, refusal) =
            send(&st, RECORDS_PATH, "s3cret", batch(old, &[], Cursor::START)).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(refusal["writer"], json!(new));
        let (status, now) = send(&st, STATE_PATH, "s3cret", json!({"partition": 1})).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(now["accepted"], json!(Cursor::START));
    }
}
