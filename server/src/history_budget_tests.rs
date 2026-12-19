use super::{default_history_reserve_bytes, history_budget_bytes};

const GB: u64 = 1_000_000_000;
const GIB: u64 = 1024 * 1024 * 1024;

#[test]
fn engine_host_budget_fits_in_free_space() {
    // #1781 observed: 25 GB root, 10 GB free, 1.5 GB read model. The old
    // formula gave ~15 GB (> free). Now: 1.5 + (10 - 2.5) = 9 GB.
    let cap = 25 * GB;
    let reserve = default_history_reserve_bytes(cap);
    assert_eq!(reserve, cap / 100 * 10);
    let budget = history_budget_bytes(cap, 10 * GB, 1_500_000_000, 0, reserve);
    assert!(budget < 10 * GB, "budget {budget} must fit in free space");
    assert_eq!(budget, 1_500_000_000 + 10 * GB - reserve);
}

#[test]
fn capacity_share_caps_a_mostly_empty_disk() {
    let cap = 1000 * GB;
    let budget = history_budget_bytes(cap, 990 * GB, 0, 0, 100 * GB);
    assert_eq!(budget, cap / 100 * 60);
}

#[test]
fn free_below_reserve_leaves_only_the_current_store() {
    assert_eq!(
        history_budget_bytes(100 * GB, GB, 3 * GB, 0, 10 * GB),
        3 * GB
    );
}

#[test]
fn terminal_archive_footprint_is_deducted_from_the_share() {
    // #2274: the never-pruned terminal archive counts against the history
    // share, so a mostly empty disk caps the evictable read model at
    // share - archive rather than letting both grow to the full share.
    let cap = 1000 * GB;
    let share = cap / 100 * 60;
    let budget = history_budget_bytes(cap, 990 * GB, 0, 50 * GB, 100 * GB);
    assert_eq!(budget, share - 50 * GB);
    // An archive larger than the share leaves no evictable budget.
    assert_eq!(history_budget_bytes(cap, 990 * GB, 0, cap, 100 * GB), 0);
}

#[test]
fn saturates_instead_of_overflowing() {
    assert_eq!(
        history_budget_bytes(u64::MAX, u64::MAX, u64::MAX, 0, 0),
        u64::MAX / 100 * 60
    );
}

#[test]
fn volume_dir_of_bare_relative_file_is_measurable() {
    let d = super::volume_dir_of(std::path::Path::new("read-model.sqlite"));
    assert_eq!(d, std::path::PathBuf::from("."));
    #[cfg(unix)]
    assert!(super::disk_space_bytes(&d).is_some());
    assert_eq!(
        super::volume_dir_of(std::path::Path::new("a/b.db")),
        std::path::PathBuf::from("a")
    );
}

#[test]
fn reserve_is_floored_and_capped() {
    assert_eq!(default_history_reserve_bytes(1000 * GB), 100 * GB);
    assert_eq!(default_history_reserve_bytes(10 * GB), 2 * GIB);
    // A 3 GiB dev disk: the 2 GiB floor is capped to half the volume.
    assert_eq!(default_history_reserve_bytes(3 * GIB), 3 * GIB / 2);
    assert_eq!(default_history_reserve_bytes(0), 0);
}
