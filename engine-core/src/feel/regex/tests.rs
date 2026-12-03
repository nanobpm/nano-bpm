use super::*;

fn re(p: &str, f: &str) -> Regex {
    Regex::new(p, f).unwrap()
}

fn steps() -> u64 {
    STEP_BUDGET
}

#[test]
fn basic_matches() {
    assert!(re("^a.c$", "").is_match("abc", &mut steps()).unwrap());
    assert!(!re("^a.c$", "").is_match("abbc", &mut steps()).unwrap());
    assert!(re("[0-9]+", "").is_match("xx42", &mut steps()).unwrap());
    assert!(re("foo|bar", "").is_match("a bar b", &mut steps()).unwrap());
    assert!(re("AB", "i").is_match("xxabyy", &mut steps()).unwrap());
    assert!(re("a{2,3}", "").is_match("aaa", &mut steps()).unwrap());
    assert!(!re("^a{2,3}$", "").is_match("a", &mut steps()).unwrap());
    assert!(re("^a$", "m").is_match("b\na\nc", &mut steps()).unwrap());
    assert!(!re("^a$", "").is_match("b\na\nc", &mut steps()).unwrap());
}

#[test]
fn replace_and_split() {
    assert_eq!(
        re("a", "")
            .replace_all("banana", "o", &mut steps())
            .unwrap(),
        "bonono"
    );
    assert_eq!(
        re("(\\w+)@(\\w+)", "")
            .replace_all("a@b", "$2.$1", &mut steps())
            .unwrap(),
        "b.a"
    );
    assert_eq!(
        re("\\s*,\\s*", "").split("a, b ,c", &mut steps()).unwrap(),
        vec!["a", "b", "c"]
    );
}

#[test]
fn leftmost_first_priority_matches_backtracking_semantics() {
    // Greedy vs lazy-ignored alternation order: first branch wins.
    assert_eq!(
        re("a|ab", "").find_all("ab", &mut steps()).unwrap(),
        vec!["a"]
    );
    assert_eq!(
        re("ab|a", "").find_all("ab", &mut steps()).unwrap(),
        vec!["ab"]
    );
    assert_eq!(
        re("a*", "")
            .replace_all("baaac", "-", &mut steps())
            .unwrap(),
        "-b--c-"
    );
    assert_eq!(
        re("(a+)(b?)", "")
            .replace_all("aab", "[$1|$2]", &mut steps())
            .unwrap(),
        "[aa|b]"
    );
    assert_eq!(
        re("x(y)?z", "")
            .replace_all("xz", "<$1>", &mut steps())
            .unwrap(),
        "<>"
    );
}

/// Red/green for #2301 item 3: a pathological pattern was exponential (or, for
/// an empty-matching star, unbounded recursion) in the old backtracker.
#[test]
fn pathological_patterns_finish_quickly() {
    let input = format!("{}c", "a".repeat(5_000));
    assert!(!re("^(a*)*b$", "").is_match(&input, &mut steps()).unwrap());
    assert!(!re("^(a|a)*b$", "").is_match(&input, &mut steps()).unwrap());
    assert!(!re("^(a|aa)+b$", "").is_match(&input, &mut steps()).unwrap());
    assert!(re("(a*)*", "").is_match("b", &mut steps()).unwrap());
}

#[test]
fn compile_limits_are_typed_errors() {
    assert!(Regex::new("a{1001}", "").is_err());
    assert!(Regex::new("a{5,2}", "").is_err());
    assert!(Regex::new(&"(".repeat(MAX_NESTING + 1), "").is_err());
    let deep = format!(
        "{}a{}",
        "(".repeat(MAX_NESTING + 1),
        ")".repeat(MAX_NESTING + 1)
    );
    assert!(Regex::new(&deep, "").is_err());
    // Program blow-up through nested repetition is refused, not allocated.
    assert!(Regex::new("((a{1000}){1000}){1000}", "").is_err());
    assert!(Regex::new(&"a".repeat(MAX_PATTERN_CHARS + 1), "").is_err());
}

#[test]
fn step_budget_is_a_typed_error() {
    // A large program against a large input exceeds the step budget.
    let r = re("(?:a?){1000}(?:a?){1000}b", "");
    let input = "a".repeat(20_000);
    let err = r.is_match(&input, &mut steps()).unwrap_err();
    assert!(err.0.contains("step budget"), "{err:?}");
}

/// #2301 review: every compiled copy of a character class shares ONE item
/// buffer, so repeating a large class cannot multiply its storage under the
/// instruction cap.
#[test]
fn repeated_class_copies_share_their_items() {
    let class: String = (0..9_000u32)
        .map(|i| char::from_u32(0x4E00 + i).unwrap_or('a'))
        .collect();
    let re = Regex::new(&format!("(?:[{class}]{{1000}}){{4}}"), "").unwrap();
    let mut first: Option<&std::rc::Rc<[ClassItem]>> = None;
    let mut copies = 0;
    for inst in &re.prog {
        if let Inst::Class(items, _) = inst {
            copies += 1;
            match first {
                None => first = Some(items),
                Some(f) => assert!(std::rc::Rc::ptr_eq(f, items)),
            }
        }
    }
    assert_eq!(copies, 4_000);
}

#[test]
fn one_match_cannot_amplify_past_the_output_cap() {
    let r = re("a+", "");
    let input = "a".repeat(100_000);
    let template = "$0".repeat(200);
    let err = r.replace_all(&input, &template, &mut steps()).unwrap_err();
    assert!(err.0.contains("replacement output exceeds"), "{}", err.0);
}

#[test]
fn many_groups_times_repeated_optionals_is_rejected_at_compile() {
    // #2301: 4,000 empty groups plus a large repeated-optional body would hold
    // thousands of 8,002-slot capture vectors live during one search.
    let pattern = format!("{}(?:(?:a?){{1000}}){{20}}", "()".repeat(4000));
    let err = Regex::new(&pattern, "")
        .err()
        .map(|e| e.0)
        .unwrap_or_default();
    assert!(err.contains("capture cells"), "{err}");
}

#[test]
fn large_class_scans_are_charged_per_entry() {
    // #2301: a ~3,000-entry class against a long non-matching input must spend
    // the step budget per inspected entry, not one tick per class instruction.
    let class: String = (0..3000u32)
        .filter_map(|i| char::from_u32(0x4E00 + i))
        .collect();
    let r = re(&format!("[{class}]"), "");
    let input = "a".repeat(10_000);
    let err = r
        .is_match(&input, &mut steps())
        .err()
        .map(|e| e.0)
        .unwrap_or_default();
    assert!(err.contains("step budget"), "{err}");
}

/// A zero-width match found ahead of the cursor must be replaced exactly once
/// (#2301): `replace("ab", "$", "X")` is `"abX"`, not `"abXX"`.
#[test]
fn replace_zero_width_match_ahead_of_cursor_once() {
    let cases = [
        ("$", "ab", "abX"),
        ("^", "ab", "Xab"),
        ("x*", "ab", "XaXbX"),
        ("b|$", "ab", "aXX"),
    ];
    for (pat, input, want) in cases {
        let got = Regex::new(pat, "")
            .unwrap()
            .replace_all(input, "X", &mut steps())
            .unwrap();
        assert_eq!(got, want, "pattern {pat:?}");
    }
}

/// Each search allocates a per-instruction mark table and a slot vector,
/// so a pattern with a large program matched many times must pay for that
/// setup per search, not only per VM step (#2301 review).
#[test]
fn per_search_setup_is_charged() {
    let r = re(
        "a|bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
        "",
    );
    let input = "a".repeat(50);
    let mut s = steps();
    let found = r.find_all(&input, &mut s).unwrap();
    assert_eq!(found.len(), 50);
    let spent = STEP_BUDGET - s;
    let floor = u64::try_from(50 * r.program_len()).unwrap();
    assert!(
        spent >= floor,
        "spent {spent} < per-search setup floor {floor}"
    );
}
