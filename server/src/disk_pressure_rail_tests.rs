use nano_server_storage::disk_pressure::DiskPressure;

use super::{disk_pressure_shed_reason, observe_disk_pressure};

#[test]
fn creates_are_rejected_only_while_below_the_reserve() {
    // A local tracker, never the process-global one, so this cannot shed
    // creates in concurrently running tests.
    let p = DiskPressure::new();
    p.set_reserve(2 * 1024 * 1024 * 1024);
    observe_disk_pressure(&p, Some(10 * 1024 * 1024 * 1024));
    assert_eq!(disk_pressure_shed_reason(&p), None);
    observe_disk_pressure(&p, Some(1024 * 1024 * 1024));
    let reason = disk_pressure_shed_reason(&p).expect("below reserve sheds");
    assert!(reason.contains("1024 MiB"), "{reason}");
    assert!(reason.contains("2048 MiB"), "{reason}");
    observe_disk_pressure(&p, Some(3 * 1024 * 1024 * 1024));
    assert_eq!(disk_pressure_shed_reason(&p), None);
}

#[test]
fn the_tightest_measurable_volume_decides() {
    assert_eq!(super::min_known_free(&[Some(10), Some(3)]), Some(3));
    assert_eq!(super::min_known_free(&[None, Some(7)]), Some(7));
    assert_eq!(super::min_known_free(&[None, None]), None);
    assert_eq!(super::min_known_free(&[]), None);
}

#[test]
fn forwarded_creates_obey_disk_pressure_without_placement_protection() {
    let p = DiskPressure::new();
    p.set_reserve(2 * 1024 * 1024 * 1024);
    observe_disk_pressure(&p, Some(1024 * 1024 * 1024));
    let (status, reason) = super::forwarded_create_admission(false, || None, &p)
        .expect("degraded owner rejects forwarded creates");
    assert_eq!(status, 503);
    assert!(reason.starts_with("Disk pressure"), "{reason}");
    // Placement protection on: the full gate (which includes the rail)
    // decides and its shed is rerouteable.
    let (_, rerouted) =
        super::forwarded_create_admission(true, || Some("x".to_string()), &p).unwrap();
    assert!(
        rerouted.starts_with(super::PLACEMENT_SHED_MARKER),
        "{rerouted}"
    );
    observe_disk_pressure(&p, Some(3 * 1024 * 1024 * 1024));
    assert_eq!(super::forwarded_create_admission(false, || None, &p), None);
}

#[test]
fn an_unarmed_rail_never_sheds() {
    let p = DiskPressure::new();
    observe_disk_pressure(&p, Some(0));
    assert_eq!(disk_pressure_shed_reason(&p), None);
}
