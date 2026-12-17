use super::ReadExporterCfg;

/// Every exporter-endpoint log site renders through `endpoint_for_log`,
/// which must never leak userinfo or query credentials (issue #2302).
#[test]
fn endpoint_for_log_redacts_credentials() {
    let shown =
        ReadExporterCfg::endpoint_for_log(Some("https://user:pw@exp.example/ingest?token=abc"));
    assert!(!shown.contains("pw") && !shown.contains("abc") && !shown.contains("user"));
    assert_eq!(ReadExporterCfg::endpoint_for_log(None), "<unset>");
}
