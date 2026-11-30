//! Shared engine-row → REST-model value conversions.

/// Builds a `chrono` UTC datetime from a `_ms` epoch stamp, clamping to the epoch
/// on the (impossible) overflow so the mapper is total. A `u64` past `i64::MAX`
/// would wrap to a negative instant under an `as` cast, so the conversion is
/// checked (`i64::try_from`) and falls back to the epoch out of range.
pub fn ms_to_datetime(ms: u64) -> chrono::DateTime<chrono::Utc> {
    i64::try_from(ms)
        .ok()
        .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis)
        .unwrap_or_else(epoch)
}

/// A placeholder timestamp. The clock-free engine does not record wall-clock
/// times for process instances, so their read projections report the Unix
/// epoch. (Incidents do carry a real `created_at` fed in at command time.)
#[allow(
    clippy::expect_used,
    reason = "infallible by construction: from_timestamp(0, 0) is the Unix epoch, always a valid DateTime"
)]
pub fn epoch() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0).expect("epoch is valid")
}

/// A row's tenant id, defensively mapping an unset/empty tenant to the engine's
/// canonical default tenant ([`nanobpmn_engine_core::DEFAULT_TENANT`], the literal
/// `<default>`) the REST surface reports elsewhere. Engine rows normally already
/// carry `DEFAULT_TENANT`; this only backfills a row that somehow lacks one.
pub fn tenant_or_default(tenant_id: &str) -> String {
    if tenant_id.is_empty() {
        nanobpmn_engine_core::DEFAULT_TENANT.to_string()
    } else {
        tenant_id.to_string()
    }
}

/// Decodes a spec `ClearableDateTime` request field (`spec/common-schemas.yaml`)
/// into the engine's three-way update: `Ok(None)` preserves the persisted value
/// (field omitted or JSON `null`), `Ok(Some(None))` clears it (the empty
/// string), and `Ok(Some(Some(rfc3339)))` sets it. Any other string is not a
/// valid `ClearableDateTime` and is rejected with a message naming `field`.
///
/// The single canonical decoder for both the gateway server and the in-browser
/// engine, so the two surfaces cannot drift on clear-vs-preserve.
pub fn clearable_date(
    field: &str,
    value: &Option<crate::types::Nullable<crate::models::ClearableDateTime>>,
) -> Result<Option<Option<String>>, String> {
    use crate::models::ClearableDateTime as C;
    use crate::types::Nullable;
    match value {
        None | Some(Nullable::Null) => Ok(None),
        Some(Nullable::Present(C::DateTimeUtc(dt))) => Ok(Some(Some(dt.to_rfc3339()))),
        Some(Nullable::Present(C::String(s))) if s.is_empty() => Ok(Some(None)),
        Some(Nullable::Present(C::String(s))) => s
            .parse::<chrono::DateTime<chrono::Utc>>()
            .map(|dt| Some(Some(dt.to_rfc3339())))
            .map_err(|_| {
                format!("`{field}` must be an RFC 3339 date-time or an empty string to clear it")
            }),
    }
}

/// The rejection detail for a create-by-version-tag request (8.11
/// `ProcessInstanceCreationInstructionByVersionTag`). Nano records no process
/// version tags (every definition reports `versionTag: null`), so no deployed
/// definition can match one; the request is rejected rather than silently
/// started on the latest version. Shared by the gateway and the wasm engine.
pub fn version_tag_create_rejection(process_definition_id: &str, version_tag: &str) -> String {
    format!(
        "No deployed process '{process_definition_id}' with version tag '{version_tag}': \
         nano does not record process version tags."
    )
}

#[cfg(test)]
mod clearable_date_tests {
    use super::clearable_date;
    use crate::models::ClearableDateTime as C;
    use crate::types::Nullable;

    #[test]
    fn omitted_and_null_preserve() {
        assert_eq!(clearable_date("dueDate", &None), Ok(None));
        assert_eq!(clearable_date("dueDate", &Some(Nullable::Null)), Ok(None));
    }

    #[test]
    fn empty_string_clears_and_date_sets() {
        let clear = Some(Nullable::Present(C::String(String::new())));
        assert_eq!(clearable_date("dueDate", &clear), Ok(Some(None)));
        let dt = "2026-01-02T03:04:05Z"
            .parse::<chrono::DateTime<chrono::Utc>>()
            .unwrap();
        let set = Some(Nullable::Present(C::DateTimeUtc(dt)));
        assert_eq!(
            clearable_date("dueDate", &set),
            Ok(Some(Some(dt.to_rfc3339())))
        );
    }

    #[test]
    fn wire_spellings_round_trip() {
        let parse = |raw: &str| serde_json::from_str::<C>(raw).unwrap();
        let v = Some(Nullable::Present(parse("\"\"")));
        assert_eq!(clearable_date("dueDate", &v), Ok(Some(None)));
        let v = Some(Nullable::Present(parse("\"2026-01-02T03:04:05Z\"")));
        assert!(matches!(clearable_date("dueDate", &v), Ok(Some(Some(_)))));
    }

    #[test]
    fn garbage_is_rejected() {
        let v = Some(Nullable::Present(C::String("tomorrow".into())));
        assert!(clearable_date("dueDate", &v).is_err());
    }
}
