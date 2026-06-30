use utcp_core::test_utils::*;

#[test]
fn test_number_range_within_bounds() {
    let result = validate_number_range(5.0, 0.0, 10.0, true, true);
    assert_eq!(result, ValidationResult::Valid);
}

#[test]
fn test_number_range_at_min_inclusive() {
    let result = validate_number_range(0.0, 0.0, 10.0, true, true);
    assert_eq!(result, ValidationResult::Valid);
}

#[test]
fn test_number_range_at_min_exclusive() {
    let result = validate_number_range(0.0, 0.0, 10.0, false, true);
    assert!(matches!(result, ValidationResult::OutOfRange { .. }));
}

#[test]
fn test_number_range_at_max_inclusive() {
    let result = validate_number_range(10.0, 0.0, 10.0, true, true);
    assert_eq!(result, ValidationResult::Valid);
}

#[test]
fn test_number_range_at_max_exclusive() {
    let result = validate_number_range(10.0, 0.0, 10.0, true, false);
    assert!(matches!(result, ValidationResult::OutOfRange { .. }));
}

#[test]
fn test_number_range_out_of_bounds() {
    let result = validate_number_range(15.0, 0.0, 10.0, true, true);
    if let ValidationResult::OutOfRange { min, max, got } = result {
        assert_eq!(min, 0.0);
        assert_eq!(max, 10.0);
        assert_eq!(got, 15.0);
    } else {
        panic!("Expected OutOfRange");
    }
}

#[test]
fn test_string_length_valid() {
    let result = validate_string_length("hello", 1, 10);
    assert_eq!(result, ValidationResult::Valid);
}

#[test]
fn test_string_length_too_short() {
    let result = validate_string_length("hi", 5, 10);
    if let ValidationResult::LengthViolation { min, max, got } = result {
        assert_eq!(min, 5);
        assert_eq!(max, 10);
        assert_eq!(got, 2);
    } else {
        panic!("Expected LengthViolation");
    }
}

#[test]
fn test_string_length_too_long() {
    let result = validate_string_length("hello world", 1, 5);
    if let ValidationResult::LengthViolation { min, max, got } = result {
        assert_eq!(min, 1);
        assert_eq!(max, 5);
        assert_eq!(got, 11);
    } else {
        panic!("Expected LengthViolation");
    }
}

#[test]
fn test_string_length_unicode() {
    let result = validate_string_length("Γεια", 1, 10);
    assert_eq!(result, ValidationResult::Valid);

    let result = validate_string_length("Γεια σου κόσμε", 1, 5);
    assert!(matches!(result, ValidationResult::LengthViolation { .. }));
}

#[test]
fn test_enum_valid_value() {
    let allowed = vec!["red".to_string(), "green".to_string(), "blue".to_string()];
    let result = validate_enum("red", &allowed);
    assert_eq!(result, ValidationResult::Valid);
}

#[test]
fn test_enum_invalid_value() {
    let allowed = vec!["red".to_string(), "green".to_string(), "blue".to_string()];
    let result = validate_enum("yellow", &allowed);

    if let ValidationResult::EnumViolation { allowed: a, got } = result {
        assert_eq!(got, "yellow");
        assert!(a.contains(&"red".to_string()));
    } else {
        panic!("Expected EnumViolation");
    }
}

#[test]
fn test_regex_valid_email() {
    let result = validate_regex("test@example.com", r"^[^@]+@[^@]+\.[^@]+$");
    assert_eq!(result, ValidationResult::Valid);
}

#[test]
fn test_regex_invalid_email() {
    let result = validate_regex("not-an-email", r"^[^@]+@[^@]+\.[^@]+$");
    assert!(matches!(result, ValidationResult::RegexFailed { .. }));
}

#[test]
fn test_regex_uuid_pattern() {
    let result = validate_regex(
        "550e8400-e29b-41d4-a716-446655440000",
        r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    );
    assert_eq!(result, ValidationResult::Valid);

    let result = validate_regex("not-a-uuid", r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$");
    assert!(matches!(result, ValidationResult::RegexFailed { .. }));
}
