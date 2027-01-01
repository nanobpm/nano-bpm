use super::*;

#[test]
fn colliding_messages_group_into_one_row() {
    assert_eq!(java_string_hash("Aa"), java_string_hash("BB"));
    let rows = group_incident_errors_by_hash(vec![
        ("BB".to_string(), 2),
        ("Aa".to_string(), 1),
        ("Aa".to_string(), 1),
        ("other".to_string(), 3),
    ]);
    assert_eq!(rows.len(), 2);
    let collided = rows.iter().find(|r| r.0 == java_string_hash("Aa")).cloned();
    assert_eq!(
        collided,
        Some((java_string_hash("Aa"), "Aa".to_string(), 2))
    );
}
