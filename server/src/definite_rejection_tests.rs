use super::{is_definite_message_rejection, is_definite_rejection};

#[test]
fn only_mapped_refusals_are_definite() {
    assert!(is_definite_rejection(400));
    assert!(is_definite_rejection(409));
    assert!(
        !is_definite_rejection(403),
        "a signal peer's 403 must not end the broadcast (#3535 review)"
    );
    assert!(
        is_definite_message_rejection(403),
        "a message authorization denial (#3440)"
    );
    assert!(is_definite_message_rejection(400));
    assert!(is_definite_message_rejection(409));
    for s in [200u16, 401, 404, 408, 413, 429, 500, 502, 503, 504] {
        assert!(
            !is_definite_rejection(s),
            "{s} must not be a definite rejection"
        );
    }
}
