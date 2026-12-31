//! Batch operation REST handlers: `getBatchOperation`, `suspendBatchOperation`,
//! `resumeBatchOperation` and `cancelBatchOperation`, with their area-only
//! helper. Moved verbatim out of `main.rs` (#4176, ADR 0064); the only change
//! is `pub(crate)` on the moved methods. The batch operation searches live in
//! `search/`; the store, its executor and the response projections shared with
//! those searches stay in `main.rs`.

use crate::*;

#[cfg(test)]
#[path = "batch_operations_tests.rs"]
mod tests;

/// Parses a `batchOperationKey` path value into a numeric key. Camunda answers
/// a non-numeric key on the lifecycle endpoints with `400 Bad Request` and this
/// wording, and on `GET` with a `404` (#2237, observed on 8.10.6).
fn parse_batch_operation_key(raw: &str) -> Result<u64, String> {
    raw.parse::<u64>().map_err(|_| {
        format!(
            "Batch operation id '{raw}' is not a valid number. Legacy Batch Operation IDs are not supported!"
        )
    })
}

impl ServerImpl {
    /// `GET /v2/batch-operations/{batchOperationKey}`.
    pub(crate) async fn get_batch_operation_impl(
        &self,
        path_params: &models::GetBatchOperationPathParams,
    ) -> Result<apis::batch_operation::GetBatchOperationResponse, ()> {
        use apis::batch_operation::GetBatchOperationResponse as Resp;
        // Camunda looks a non-numeric id up as a (legacy) string id: 404.
        let Ok(key) = parse_batch_operation_key(&path_params.batch_operation_key) else {
            return Ok(Resp::Status404_TheBatchOperationIsNotFound(rejection(
                ProblemKind::NotFound,
                format!(
                    "Batch Operation with id '{}' not found",
                    path_params.batch_operation_key
                ),
            )));
        };
        // #4136: a batch operation the caller cannot read is `403`. The spec
        // declares no 403 here, so `engine_forbidden::guard` sets the status.
        let visible = self.read_scope(ReadFamily::BatchOperation).await;
        match self.batch_operations.get(key) {
            Some(rec) if !visible.admits(&rec.key.to_string()) => Ok(
                Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(
                    ReadFamily::BatchOperation.forbidden(),
                ),
            ),
            Some(rec) => Ok(Resp::Status200_TheBatchOperationWasFound(
                batch_operation_response(&rec),
            )),
            None => Ok(Resp::Status404_TheBatchOperationIsNotFound(rejection(
                ProblemKind::NotFound,
                format!("Batch operation with key '{key}' not found."),
            ))),
        }
    }

    /// `POST /v2/batch-operations/{batchOperationKey}/suspension`.
    pub(crate) async fn suspend_batch_operation_impl(
        &self,
        path_params: &models::SuspendBatchOperationPathParams,
    ) -> Result<apis::batch_operation::SuspendBatchOperationResponse, ()> {
        use apis::batch_operation::SuspendBatchOperationResponse as Resp;
        let key = match parse_batch_operation_key(&path_params.batch_operation_key) {
            Ok(k) => k,
            Err(detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    nanobpmn_request_diagnostics::BAD_REQUEST_TITLE,
                    400,
                    detail,
                )));
            }
        };
        Ok(
            match self
                .batch_operations
                .transition(key, models::BatchOperationStateEnum::Suspended)
            {
                BatchLifecycleOutcome::Ok => {
                    Resp::Status204_TheBatchOperationPauseRequestWasCreated
                }
                BatchLifecycleOutcome::Invalid { detail } => {
                    Resp::Status400_TheProvidedDataIsNotValid(problem("INVALID_STATE", 400, detail))
                }
                BatchLifecycleOutcome::NotFound => Resp::Status404_NotFound(rejection(
                    ProblemKind::NotFound,
                    format!("Batch operation with key '{key}' not found."),
                )),
            },
        )
    }

    /// `POST /v2/batch-operations/{batchOperationKey}/resumption`.
    pub(crate) async fn resume_batch_operation_impl(
        &self,
        path_params: &models::ResumeBatchOperationPathParams,
    ) -> Result<apis::batch_operation::ResumeBatchOperationResponse, ()> {
        use apis::batch_operation::ResumeBatchOperationResponse as Resp;
        let key = match parse_batch_operation_key(&path_params.batch_operation_key) {
            Ok(k) => k,
            Err(detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    nanobpmn_request_diagnostics::BAD_REQUEST_TITLE,
                    400,
                    detail,
                )));
            }
        };
        Ok(
            match self
                .batch_operations
                .transition(key, models::BatchOperationStateEnum::Active)
            {
                BatchLifecycleOutcome::Ok => {
                    Resp::Status204_TheBatchOperationResumeRequestWasCreated
                }
                BatchLifecycleOutcome::Invalid { detail } => {
                    Resp::Status400_TheProvidedDataIsNotValid(problem("INVALID_STATE", 400, detail))
                }
                BatchLifecycleOutcome::NotFound => Resp::Status404_NotFound(rejection(
                    ProblemKind::NotFound,
                    format!("Batch operation with key '{key}' not found."),
                )),
            },
        )
    }

    /// `POST /v2/batch-operations/{batchOperationKey}/cancellation`.
    pub(crate) async fn cancel_batch_operation_impl(
        &self,
        path_params: &models::CancelBatchOperationPathParams,
    ) -> Result<apis::batch_operation::CancelBatchOperationResponse, ()> {
        use apis::batch_operation::CancelBatchOperationResponse as Resp;
        let key = match parse_batch_operation_key(&path_params.batch_operation_key) {
            Ok(k) => k,
            Err(detail) => {
                return Ok(Resp::Status400_TheProvidedDataIsNotValid(problem(
                    nanobpmn_request_diagnostics::BAD_REQUEST_TITLE,
                    400,
                    detail,
                )));
            }
        };
        Ok(
            match self
                .batch_operations
                .transition(key, models::BatchOperationStateEnum::Canceled)
            {
                BatchLifecycleOutcome::Ok => {
                    Resp::Status204_TheBatchOperationCancelRequestWasCreated
                }
                BatchLifecycleOutcome::Invalid { detail } => {
                    Resp::Status400_TheProvidedDataIsNotValid(problem("INVALID_STATE", 400, detail))
                }
                BatchLifecycleOutcome::NotFound => Resp::Status404_NotFound(rejection(
                    ProblemKind::NotFound,
                    format!("Batch operation with key '{key}' not found."),
                )),
            },
        )
    }
}
