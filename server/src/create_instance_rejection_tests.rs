use apis::process_instance::CreateProcessInstanceResponse as Resp;
use nanobpmn_engine_core::EngineError;

use super::*;

/// #1981: an UNAVAILABLE engine rejection on the direct create path is a
/// retryable 503 with the shared `UNAVAILABLE` title — not an HTTP 500.
#[test]
fn unavailable_create_rejection_is_503() {
    let e = EngineError::InstanceUnavailable { instance_key: 7 };
    match create_instance_rejection_response(CreateRejection::from(e.problem())) {
        Resp::Status503_TheServiceIsCurrentlyUnavailable(p) => {
            assert_eq!(p.status, 503);
            assert_eq!(p.title, "UNAVAILABLE");
            assert_eq!(p.detail, e.problem().detail);
        }
        other => panic!("expected 503, got {other:?}"),
    }
}

/// Every rejection class lands on the generated variant of its status,
/// with the shared class title (the create endpoint has no 404 variant).
#[test]
fn every_problem_kind_maps_to_its_create_variant() {
    for kind in ProblemKind::ALL {
        let r = CreateRejection {
            status: kind.status(),
            title: kind.title(),
            detail: "d".into(),
        };
        let (status, title) = match create_instance_rejection_response(r) {
            Resp::Status400_TheProvidedDataIsNotValid(p) => (p.status, p.title),
            Resp::Status409_TheProcessInstanceCreationWasRejectedDueToABusinessIDUniquenessConflict(p) => {
                (p.status, p.title)
            }
            Resp::Status503_TheServiceIsCurrentlyUnavailable(p) => (p.status, p.title),
            // No 403 variant: the body keeps its 403 status and
            // `engine_forbidden::layer` answers it with HTTP 403 (#2828).
            Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(p)
                if kind == ProblemKind::Forbidden =>
            {
                (p.status, p.title)
            }
            other => panic!("{kind:?}: unexpected variant {other:?}"),
        };
        match kind {
            ProblemKind::NotFound => {
                assert_eq!((status, title.as_str()), (400, "INVALID_ARGUMENT"));
            }
            _ => assert_eq!((status, title.as_str()), (kind.status(), kind.title())),
        }
    }
}

/// #1981 review: a peer's forwarded business-ID conflict is the same 409
/// variant, with the same title, as the local engine rejection, so the
/// response never depends on which node received the create.
#[test]
fn forwarded_create_conflict_matches_local_rejection() {
    let e = EngineError::BusinessIdAlreadyAssigned { instance_key: 7 };
    let local = create_instance_rejection_response(CreateRejection::from(e.problem()));
    let forwarded = forwarded_create_conflict(e.problem().detail);
    for r in [local, forwarded] {
        match r {
            Resp::Status409_TheProcessInstanceCreationWasRejectedDueToABusinessIDUniquenessConflict(p) => {
                assert_eq!((p.status, p.title.as_str()), (409, ProblemKind::InvalidState.title()));
            }
            other => panic!("expected 409, got {other:?}"),
        }
    }
}

/// Non-engine create failures keep their status; an unknown status is 500.
#[test]
fn non_engine_rejections_keep_their_status() {
    assert_eq!(
        CreateRejection::from((503, "x".to_string())).title,
        "UNAVAILABLE"
    );
    assert_eq!(
        CreateRejection::from((400, "x".to_string())).title,
        "INVALID_ARGUMENT"
    );
    assert!(matches!(
        create_instance_rejection_response(CreateRejection::from((500, "x".to_string()))),
        Resp::Status500_AnInternalErrorOccurredWhileProcessingTheRequest(_)
    ));
}
