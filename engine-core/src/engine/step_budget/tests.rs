use super::{admit, Admission};

/// Exhaustive up to a bound: over any number of attempts, exactly `max` run
/// and every later one parks, and the count never exceeds `max`.
#[test]
fn admits_exactly_the_budget_then_parks() {
    for max in 0u32..=8 {
        let mut used = 0;
        let mut runs = 0;
        for attempt in 0u32..20 {
            let (decision, next) = admit(used, max);
            assert!(next <= max);
            match decision {
                Admission::Run => {
                    assert!(attempt < max);
                    runs += 1;
                }
                Admission::Park => assert!(attempt >= max),
            }
            used = next;
        }
        assert_eq!(runs, max);
    }
    assert_eq!(admit(u32::MAX, u32::MAX), (Admission::Park, u32::MAX));
}
