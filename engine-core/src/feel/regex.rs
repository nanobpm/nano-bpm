//! A compact, dependency-free, **bounded** regular-expression engine (#2301).
//!
//! Supports the common subset used by the FEEL `matches`, `replace`, `split`
//! and `extract` builtins: literals, `.`, character classes (`[...]` with
//! ranges, negation and the `\d \w \s` shorthands), anchors `^`/`$`, the
//! quantifiers `* + ?` and `{n}`/`{n,}`/`{n,m}`, alternation `|`, and
//! capturing/non-capturing groups. Flags `i` (case-insensitive), `s` (dot
//! matches newline) and `m` (multiline anchors) are honoured.
//!
//! # Boundedness
//!
//! Matching is a **Pike VM** (Thompson NFA simulation with captures and
//! leftmost-first thread priority), not a recursive backtracker: at every input
//! position each program instruction runs at most once, so a search is
//! `O(input × program)` and never recurses. On top of that:
//!
//! - a pattern longer than [`MAX_PATTERN_CHARS`], nested deeper than
//!   [`MAX_NESTING`], with a repetition count over [`MAX_REPEAT`], or compiling
//!   to more than [`MAX_PROGRAM`] instructions is rejected at compile time;
//! - every builtin call runs against a step budget ([`STEP_BUDGET`]) shared
//!   across all its searches, and exhausting it is a typed [`RegexError`].
//!
//! The module is written to the FEEL module's `clippy::arithmetic_side_effects`
//! and `clippy::indexing_slicing` lints: no unchecked arithmetic or indexing.

/// Longest accepted pattern, in characters.
pub const MAX_PATTERN_CHARS: usize = 10_000;
/// Deepest accepted group nesting.
pub const MAX_NESTING: usize = 64;
/// Largest accepted `{n,m}` repetition bound (RE2's limit).
pub const MAX_REPEAT: usize = 1_000;
/// Largest accepted compiled program, in instructions.
pub const MAX_PROGRAM: usize = 50_000;
/// Largest output (in bytes) `replace_all` builds (#2301): a replacement that
/// re-inserts the input per match could otherwise grow quadratically before
/// any caller-side allocation charge runs.
pub const MAX_REPLACE_OUTPUT: usize = 10_000_000;
/// Largest `program × capture slots` product accepted at compile time
/// (#2301). The Pike VM holds at most a few threads per instruction, each with
/// a full capture vector, so this bounds live capture storage per search.
pub const MAX_CAPTURE_CELLS: usize = 1_000_000;
/// VM steps one builtin call may spend across all its searches.
pub const STEP_BUDGET: u64 = 20_000_000;

/// A regex compile or match failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegexError(pub String);

impl RegexError {
    fn budget() -> RegexError {
        RegexError(format!(
            "regex evaluation exceeded its step budget of {STEP_BUDGET}"
        ))
    }
}

#[derive(Clone, Debug)]
enum Inst {
    Char(char),
    Any,
    Class(std::rc::Rc<[ClassItem]>, bool), // items (shared by every copy, #2301), negated
    Start,
    End,
    Save(usize),
    Split(usize, usize),
    Jmp(usize),
    Match,
}

#[derive(Clone, Debug)]
enum ClassItem {
    Single(char),
    Range(char, char),
    Digit,
    NotDigit,
    Word,
    NotWord,
    Space,
    NotSpace,
}

pub struct Regex {
    prog: Vec<Inst>,
    slots: usize,
    icase: bool,
    dotall: bool,
    multiline: bool,
}

/// One whole-match span plus capture-group spans, in `char` units.
type Caps = Vec<Option<(usize, usize)>>;

/// A VM thread: its program counter and capture slots.
type Thread = (usize, Vec<Option<usize>>);

/// A per-call step budget.
struct Budget(u64);

impl Budget {
    fn tick(&mut self) -> Result<(), RegexError> {
        self.charge(1)
    }

    /// Charges `n` steps at once (a class scan's worst-case entry count).
    /// An overdraw drains the budget to zero, so callers can tell an
    /// exhausted allowance from any other failure (#2301).
    fn charge(&mut self, n: usize) -> Result<(), RegexError> {
        let n = u64::try_from(n).unwrap_or(u64::MAX);
        match self.0.checked_sub(n) {
            Some(left) => {
                self.0 = left;
                Ok(())
            }
            None => {
                self.0 = 0;
                Err(RegexError::budget())
            }
        }
    }
}

/// The per-search VM state threaded through the epsilon closure.
struct Vm<'a> {
    input: &'a [char],
    mark: Vec<usize>,
    generation: usize,
    budget: &'a mut Budget,
}

impl Regex {
    pub fn new(pattern: &str, flags: &str) -> Result<Regex, RegexError> {
        let chars: Vec<char> = pattern.chars().collect();
        if chars.len() > MAX_PATTERN_CHARS {
            return Err(RegexError(format!(
                "regex pattern longer than {MAX_PATTERN_CHARS} characters"
            )));
        }
        let mut p = Parser {
            chars,
            pos: 0,
            group_count: 0,
            depth: 0,
        };
        let ast = p.parse_alt()?;
        if p.pos != p.chars.len() {
            return Err(invalid());
        }
        let mut prog = vec![Inst::Save(0)];
        emit(&ast, &mut prog)?;
        push(&mut prog, Inst::Save(1))?;
        push(&mut prog, Inst::Match)?;
        let slots = p
            .group_count
            .checked_add(1)
            .and_then(|g| g.checked_mul(2))
            .ok_or_else(invalid)?;
        if prog.len().saturating_mul(slots) > MAX_CAPTURE_CELLS {
            return Err(RegexError(format!(
                "regex program × capture groups exceeds {MAX_CAPTURE_CELLS} capture cells"
            )));
        }
        Ok(Regex {
            prog,
            slots,
            icase: flags.contains('i'),
            dotall: flags.contains('s'),
            multiline: flags.contains('m'),
        })
    }

    /// The compiled program size, in instructions.
    pub fn program_len(&self) -> usize {
        self.prog.len()
    }

    pub fn is_match(&self, input: &str, steps: &mut u64) -> Result<bool, RegexError> {
        let chars: Vec<char> = input.chars().collect();
        let mut budget = Budget(*steps);
        let out = self.is_match_inner(&chars, &mut budget);
        *steps = budget.0;
        out
    }

    fn is_match_inner(&self, chars: &[char], budget: &mut Budget) -> Result<bool, RegexError> {
        Ok(self.find(chars, 0, budget)?.is_some())
    }

    /// The Pike VM: returns the captures of the leftmost-first match starting
    /// at or after `from`. `caps[0]` is the whole match, `caps[n]` group n.
    fn find(
        &self,
        input: &[char],
        from: usize,
        budget: &mut Budget,
    ) -> Result<Option<Caps>, RegexError> {
        // Each search allocates a per-instruction mark table and a slot
        // vector; charge that setup so repeated searches (find_all, split,
        // replace_all) cannot do unbudgeted work per match (#2301 review).
        budget.charge(self.prog.len().saturating_add(self.slots))?;
        let mut vm = Vm {
            input,
            mark: vec![usize::MAX; self.prog.len()],
            generation: 0,
            budget,
        };
        let mut clist: Vec<Thread> = Vec::new();
        let mut nlist: Vec<Thread> = Vec::new();
        let mut matched: Option<Vec<Option<usize>>> = None;
        let mut sp = from;
        self.add_thread(&mut vm, &mut clist, (0, vec![None; self.slots]), sp)?;
        loop {
            if clist.is_empty() && matched.is_some() {
                break;
            }
            vm.generation = vm.generation.wrapping_add(1);
            nlist.clear();
            let next_sp = sp.saturating_add(1);
            let current = input.get(sp).copied();
            for (pc, caps) in clist.drain(..) {
                vm.budget.tick()?;
                let advance = match (self.prog.get(pc), current) {
                    (Some(Inst::Match), _) => {
                        // Leftmost-first: this thread outranks every thread
                        // after it in the list, so those are cut off.
                        matched = Some(caps);
                        break;
                    }
                    (Some(Inst::Char(c)), Some(ch)) => self.char_eq(ch, *c),
                    (Some(Inst::Any), Some(ch)) => self.dotall || ch != '\n',
                    (Some(Inst::Class(items, negated)), Some(ch)) => {
                        // A class scan inspects every entry: charge each (#2301).
                        vm.budget.charge(items.len())?;
                        self.class_match(ch, items, *negated)
                    }
                    _ => false,
                };
                if advance {
                    self.add_thread(&mut vm, &mut nlist, (pc.saturating_add(1), caps), next_sp)?;
                }
            }
            if sp >= input.len() {
                break;
            }
            sp = next_sp;
            if matched.is_none() {
                // A fresh search attempt at `sp`, at the lowest priority.
                self.add_thread(&mut vm, &mut nlist, (0, vec![None; self.slots]), sp)?;
            }
            std::mem::swap(&mut clist, &mut nlist);
        }
        Ok(matched.map(|slots| {
            slots
                .chunks(2)
                .map(|pair| match pair {
                    [Some(s), Some(e)] => Some((*s, *e)),
                    _ => None,
                })
                .collect()
        }))
    }

    /// Follows the epsilon closure of `thread` at input position `sp` (an
    /// explicit stack in priority order — never recursion) and appends the
    /// consuming threads it reaches to `list`. `vm.mark` ensures each
    /// instruction is added at most once per position.
    fn add_thread(
        &self,
        vm: &mut Vm<'_>,
        list: &mut Vec<Thread>,
        thread: Thread,
        sp: usize,
    ) -> Result<(), RegexError> {
        let mut stack = vec![thread];
        while let Some((pc, mut caps)) = stack.pop() {
            vm.budget.tick()?;
            match vm.mark.get_mut(pc) {
                Some(m) if *m == vm.generation => continue,
                Some(m) => *m = vm.generation,
                None => continue,
            }
            let next = pc.saturating_add(1);
            match self.prog.get(pc) {
                Some(Inst::Jmp(t)) => stack.push((*t, caps)),
                Some(Inst::Split(a, b)) => {
                    // Pushed in reverse so `a` (higher priority) is explored first.
                    stack.push((*b, caps.clone()));
                    stack.push((*a, caps));
                }
                Some(Inst::Save(slot)) => {
                    if let Some(c) = caps.get_mut(*slot) {
                        *c = Some(sp);
                    }
                    stack.push((next, caps));
                }
                Some(Inst::Start) => {
                    let prev = sp.checked_sub(1).and_then(|i| vm.input.get(i));
                    if sp == 0 || (self.multiline && prev == Some(&'\n')) {
                        stack.push((next, caps));
                    }
                }
                Some(Inst::End) => {
                    if sp >= vm.input.len() || (self.multiline && vm.input.get(sp) == Some(&'\n')) {
                        stack.push((next, caps));
                    }
                }
                Some(_) => list.push((pc, caps)),
                None => {}
            }
        }
        Ok(())
    }

    fn char_eq(&self, a: char, b: char) -> bool {
        if self.icase {
            a.eq_ignore_ascii_case(&b) || a.to_lowercase().eq(b.to_lowercase())
        } else {
            a == b
        }
    }

    fn class_match(&self, c: char, items: &[ClassItem], negated: bool) -> bool {
        let mut hit = false;
        for item in items {
            let m = match item {
                ClassItem::Single(x) => self.char_eq(c, *x),
                ClassItem::Range(lo, hi) => {
                    (*lo..=*hi).contains(&c)
                        || (self.icase
                            && c.to_ascii_lowercase() >= lo.to_ascii_lowercase()
                            && c.to_ascii_lowercase() <= hi.to_ascii_lowercase())
                }
                ClassItem::Digit => c.is_ascii_digit(),
                ClassItem::NotDigit => !c.is_ascii_digit(),
                ClassItem::Word => c.is_alphanumeric() || c == '_',
                ClassItem::NotWord => !(c.is_alphanumeric() || c == '_'),
                ClassItem::Space => c.is_whitespace(),
                ClassItem::NotSpace => !c.is_whitespace(),
            };
            if m {
                hit = true;
                break;
            }
        }
        hit ^ negated
    }

    /// The captures and whole-match span of the first match at or after `pos`.
    fn next_span(
        &self,
        chars: &[char],
        pos: usize,
        budget: &mut Budget,
    ) -> Result<Option<(Caps, usize, usize)>, RegexError> {
        Ok(self.find(chars, pos, budget)?.and_then(|caps| {
            let (s, e) = caps.first().copied().flatten()?;
            Some((caps, s, e))
        }))
    }

    /// Replaces every match with `replacement`, expanding `$0`/`$1`… group refs.
    pub fn replace_all(
        &self,
        input: &str,
        replacement: &str,
        steps: &mut u64,
    ) -> Result<String, RegexError> {
        let chars: Vec<char> = input.chars().collect();
        let mut budget = Budget(*steps);
        let out = self.replace_all_inner(&chars, replacement, &mut budget);
        *steps = budget.0;
        out
    }

    fn replace_all_inner(
        &self,
        chars: &[char],
        replacement: &str,
        budget: &mut Budget,
    ) -> Result<String, RegexError> {
        let mut out = String::new();
        let mut pos = 0;
        while pos <= chars.len() {
            match self.next_span(chars, pos, budget)? {
                Some((caps, s, e)) => {
                    out.extend(chars.get(pos..s).unwrap_or_default());
                    if out.len() > MAX_REPLACE_OUTPUT {
                        return Err(replace_output_too_large());
                    }
                    // Template processing is work too: charge it (#2301).
                    budget.charge(replacement.len())?;
                    expand(replacement, &caps, chars, &mut out)?;
                    if e > s {
                        pos = e;
                    } else {
                        // Zero-width match: emit one char and advance.
                        if let Some(c) = chars.get(s) {
                            out.push(*c);
                        }
                        pos = s.saturating_add(1);
                    }
                }
                None => {
                    out.extend(chars.get(pos..).unwrap_or_default());
                    break;
                }
            }
        }
        Ok(out)
    }

    /// Splits `input` on matches, returning the pieces between matches.
    pub fn split(&self, input: &str, steps: &mut u64) -> Result<Vec<String>, RegexError> {
        let chars: Vec<char> = input.chars().collect();
        let mut budget = Budget(*steps);
        let out = self.split_inner(&chars, &mut budget);
        *steps = budget.0;
        out
    }

    fn split_inner(&self, chars: &[char], budget: &mut Budget) -> Result<Vec<String>, RegexError> {
        let mut out = Vec::new();
        let mut last = 0;
        let mut pos = 0;
        while pos <= chars.len() {
            match self.next_span(chars, pos, budget)? {
                Some((_, s, e)) => {
                    if e == s {
                        pos = s.saturating_add(1);
                        continue;
                    }
                    out.push(chars.get(last..s).unwrap_or_default().iter().collect());
                    last = e;
                    pos = e;
                }
                None => break,
            }
        }
        out.push(chars.get(last..).unwrap_or_default().iter().collect());
        Ok(out)
    }

    /// Returns every non-overlapping whole match in `input`, in order (the
    /// `extract` builtin's `findAllIn` semantics).
    pub fn find_all(&self, input: &str, steps: &mut u64) -> Result<Vec<String>, RegexError> {
        let chars: Vec<char> = input.chars().collect();
        let mut budget = Budget(*steps);
        let out = self.find_all_inner(&chars, &mut budget);
        *steps = budget.0;
        out
    }

    fn find_all_inner(
        &self,
        chars: &[char],
        budget: &mut Budget,
    ) -> Result<Vec<String>, RegexError> {
        let mut out = Vec::new();
        let mut pos = 0;
        while pos <= chars.len() {
            match self.next_span(chars, pos, budget)? {
                Some((_, s, e)) => {
                    out.push(chars.get(s..e).unwrap_or_default().iter().collect());
                    // Advance past the match; step one char on a zero-width hit.
                    pos = if e > s { e } else { s.saturating_add(1) };
                }
                None => break,
            }
        }
        Ok(out)
    }
}

fn replace_output_too_large() -> RegexError {
    RegexError(format!(
        "regex replacement output exceeds {MAX_REPLACE_OUTPUT} bytes"
    ))
}

/// Appends `template` with `$n` group refs expanded, failing before any
/// append that would take `out` past [`MAX_REPLACE_OUTPUT`] (#2301) — a
/// template repeating `$0` must not amplify one match unboundedly.
fn expand(
    template: &str,
    caps: &[Option<(usize, usize)>],
    input: &[char],
    out: &mut String,
) -> Result<(), RegexError> {
    let tchars: Vec<char> = template.chars().collect();
    let mut i = 0;
    while let Some(&c) = tchars.get(i) {
        let next = i.saturating_add(1);
        if c == '$' && tchars.get(next).is_some_and(char::is_ascii_digit) {
            let mut j = next;
            let mut num = String::new();
            while let Some(&d) = tchars.get(j).filter(|d| d.is_ascii_digit()) {
                num.push(d);
                j = j.saturating_add(1);
            }
            let g: usize = num.parse().unwrap_or(usize::MAX);
            if let Some(Some((s, e))) = caps.get(g) {
                let piece = input.get(*s..*e).unwrap_or_default();
                let bytes: usize = piece.iter().map(|c| c.len_utf8()).sum();
                if out.len().saturating_add(bytes) > MAX_REPLACE_OUTPUT {
                    return Err(replace_output_too_large());
                }
                out.extend(piece);
            }
            i = j;
        } else {
            if out.len().saturating_add(c.len_utf8()) > MAX_REPLACE_OUTPUT {
                return Err(replace_output_too_large());
            }
            out.push(c);
            i = next;
        }
    }
    Ok(())
}

// --- Regex AST + compiler ---------------------------------------------------

#[derive(Clone)]
enum Ast {
    Empty,
    Char(char),
    Any,
    Class(std::rc::Rc<[ClassItem]>, bool),
    Start,
    End,
    Group(Option<usize>, Box<Ast>),
    Concat(Vec<Ast>),
    Alt(Vec<Ast>),
    Star(Box<Ast>),
    Plus(Box<Ast>),
    Quest(Box<Ast>),
    Repeat(Box<Ast>, usize, Option<usize>),
}

fn push(prog: &mut Vec<Inst>, inst: Inst) -> Result<usize, RegexError> {
    if prog.len() >= MAX_PROGRAM {
        return Err(RegexError(format!(
            "regex compiles to more than {MAX_PROGRAM} instructions"
        )));
    }
    prog.push(inst);
    Ok(prog.len().saturating_sub(1))
}

fn patch(prog: &mut [Inst], at: usize, inst: Inst) {
    if let Some(slot) = prog.get_mut(at) {
        *slot = inst;
    }
}

/// Compiles `ast`. Recursion is bounded by the parser's [`MAX_NESTING`] cap,
/// and every push is checked against [`MAX_PROGRAM`], so a repetition blow-up
/// fails fast instead of allocating.
fn emit(ast: &Ast, prog: &mut Vec<Inst>) -> Result<(), RegexError> {
    match ast {
        Ast::Empty => {}
        Ast::Char(c) => {
            push(prog, Inst::Char(*c))?;
        }
        Ast::Any => {
            push(prog, Inst::Any)?;
        }
        Ast::Class(items, neg) => {
            push(prog, Inst::Class(items.clone(), *neg))?;
        }
        Ast::Start => {
            push(prog, Inst::Start)?;
        }
        Ast::End => {
            push(prog, Inst::End)?;
        }
        Ast::Group(num, inner) => {
            let slot = num.and_then(|n| n.checked_mul(2));
            if let Some(s) = slot {
                push(prog, Inst::Save(s))?;
            }
            emit(inner, prog)?;
            if let Some(s) = slot {
                push(prog, Inst::Save(s.saturating_add(1)))?;
            }
        }
        Ast::Concat(items) => {
            for it in items {
                emit(it, prog)?;
            }
        }
        Ast::Alt(branches) => emit_alt(branches, prog)?,
        Ast::Star(inner) => {
            let l1 = push(prog, Inst::Split(0, 0))?;
            let body = prog.len();
            emit(inner, prog)?;
            push(prog, Inst::Jmp(l1))?;
            let l3 = prog.len();
            patch(prog, l1, Inst::Split(body, l3));
        }
        Ast::Plus(inner) => {
            let body = prog.len();
            emit(inner, prog)?;
            let split = prog.len();
            push(prog, Inst::Split(body, split.saturating_add(1)))?;
        }
        Ast::Quest(inner) => emit_quest(inner, prog)?,
        Ast::Repeat(inner, min, max) => {
            // A copy that emits no instructions (e.g. a nested empty group)
            // emits none on every copy, so stop after the first: otherwise
            // `(?:(?:(?:){1000}){1000}){1000}` walks the AST a billion times
            // without ever tripping MAX_PROGRAM (#2301).
            let before = prog.len();
            for i in 0..*min {
                emit(inner, prog)?;
                if i == 0 && prog.len() == before {
                    break;
                }
            }
            match max {
                Some(max) => {
                    for _ in *min..*max {
                        emit_quest(inner, prog)?;
                    }
                }
                None => emit(&Ast::Star(inner.clone()), prog)?,
            }
        }
    }
    Ok(())
}

fn emit_quest(inner: &Ast, prog: &mut Vec<Inst>) -> Result<(), RegexError> {
    let l1 = push(prog, Inst::Split(0, 0))?;
    let body = prog.len();
    emit(inner, prog)?;
    let out = prog.len();
    patch(prog, l1, Inst::Split(body, out));
    Ok(())
}

/// Alternation as a chain of splits (first branch preferred), compiled
/// iteratively so a long `a|b|c|…` does not recurse per branch.
fn emit_alt(branches: &[Ast], prog: &mut Vec<Inst>) -> Result<(), RegexError> {
    let mut jumps = Vec::new();
    let last = branches.len().saturating_sub(1);
    for (idx, branch) in branches.iter().enumerate() {
        if idx == last {
            emit(branch, prog)?;
        } else {
            let split = push(prog, Inst::Split(0, 0))?;
            let first = prog.len();
            emit(branch, prog)?;
            jumps.push(push(prog, Inst::Jmp(0))?);
            let second = prog.len();
            patch(prog, split, Inst::Split(first, second));
        }
    }
    let end = prog.len();
    for j in jumps {
        patch(prog, j, Inst::Jmp(end));
    }
    Ok(())
}

// --- Parser -----------------------------------------------------------------

struct Parser {
    chars: Vec<char>,
    pos: usize,
    group_count: usize,
    depth: usize,
}

fn invalid() -> RegexError {
    RegexError("invalid regex".to_string())
}

impl Parser {
    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn peek_at(&self, ahead: usize) -> Option<char> {
        self.chars.get(self.pos.saturating_add(ahead)).copied()
    }

    fn bump(&mut self) {
        self.pos = self.pos.saturating_add(1);
    }

    fn parse_alt(&mut self) -> Result<Ast, RegexError> {
        let mut branches = vec![self.parse_concat()?];
        while self.peek() == Some('|') {
            self.bump();
            branches.push(self.parse_concat()?);
        }
        if branches.len() == 1 {
            branches.pop().ok_or_else(invalid)
        } else {
            Ok(Ast::Alt(branches))
        }
    }

    fn parse_concat(&mut self) -> Result<Ast, RegexError> {
        let mut items = Vec::new();
        while let Some(c) = self.peek() {
            if c == '|' || c == ')' {
                break;
            }
            items.push(self.parse_quant()?);
        }
        match items.len() {
            0 => Ok(Ast::Empty),
            1 => items.pop().ok_or_else(invalid),
            _ => Ok(Ast::Concat(items)),
        }
    }

    fn parse_quant(&mut self) -> Result<Ast, RegexError> {
        let atom = self.parse_atom()?;
        let q = match self.peek() {
            Some('*') => {
                self.bump();
                Ast::Star(Box::new(atom))
            }
            Some('+') => {
                self.bump();
                Ast::Plus(Box::new(atom))
            }
            Some('?') => {
                self.bump();
                Ast::Quest(Box::new(atom))
            }
            Some('{') => match self.parse_repeat()? {
                Some((min, max)) => Ast::Repeat(Box::new(atom), min, max),
                None => return Ok(atom),
            },
            _ => return Ok(atom),
        };
        // Accept and ignore a lazy `?` marker.
        if self.peek() == Some('?') {
            self.bump();
        }
        Ok(q)
    }

    fn read_number(&mut self) -> Result<Option<usize>, RegexError> {
        let mut digits = String::new();
        while let Some(c) = self.peek().filter(char::is_ascii_digit) {
            digits.push(c);
            self.bump();
        }
        if digits.is_empty() {
            return Ok(None);
        }
        match digits.parse::<usize>() {
            Ok(n) if n <= MAX_REPEAT => Ok(Some(n)),
            _ => Err(RegexError(format!(
                "regex repetition count exceeds {MAX_REPEAT}"
            ))),
        }
    }

    fn parse_repeat(&mut self) -> Result<Option<(usize, Option<usize>)>, RegexError> {
        let save = self.pos;
        self.bump(); // {
        let min = self.read_number()?;
        let (lo, hi) = if self.peek() == Some(',') {
            self.bump();
            (min.unwrap_or(0), self.read_number()?)
        } else {
            match min {
                Some(n) => (n, Some(n)),
                None => {
                    self.pos = save;
                    return Ok(None);
                }
            }
        };
        if self.peek() != Some('}') {
            self.pos = save;
            return Ok(None);
        }
        self.bump();
        if hi.is_some_and(|h| h < lo) {
            return Err(RegexError("regex repetition {n,m} with m < n".to_string()));
        }
        Ok(Some((lo, hi)))
    }

    fn parse_atom(&mut self) -> Result<Ast, RegexError> {
        match self.peek().ok_or_else(invalid)? {
            '(' => {
                self.bump();
                if self.depth >= MAX_NESTING {
                    return Err(RegexError(format!(
                        "regex groups nested deeper than {MAX_NESTING}"
                    )));
                }
                let num = if self.peek() == Some('?') && self.peek_at(1) == Some(':') {
                    self.pos = self.pos.saturating_add(2);
                    None
                } else {
                    self.group_count = self.group_count.saturating_add(1);
                    Some(self.group_count)
                };
                self.depth = self.depth.saturating_add(1);
                let inner = self.parse_alt();
                self.depth = self.depth.saturating_sub(1);
                let inner = inner?;
                if self.peek() != Some(')') {
                    return Err(invalid());
                }
                self.bump();
                Ok(Ast::Group(num, Box::new(inner)))
            }
            '[' => self.parse_class(),
            '.' => {
                self.bump();
                Ok(Ast::Any)
            }
            '^' => {
                self.bump();
                Ok(Ast::Start)
            }
            '$' => {
                self.bump();
                Ok(Ast::End)
            }
            '\\' => {
                self.bump();
                let c = self.peek().ok_or_else(invalid)?;
                self.bump();
                Ok(escape_atom(c))
            }
            c => {
                self.bump();
                Ok(Ast::Char(c))
            }
        }
    }

    fn parse_class(&mut self) -> Result<Ast, RegexError> {
        self.bump(); // [
        let negated = self.peek() == Some('^');
        if negated {
            self.bump();
        }
        let mut items = Vec::new();
        while let Some(c) = self.peek() {
            if c == ']' {
                self.bump();
                return Ok(Ast::Class(items.into(), negated));
            }
            if c == '\\' {
                self.bump();
                let e = self.peek().ok_or_else(invalid)?;
                self.bump();
                items.push(match e {
                    'd' => ClassItem::Digit,
                    'D' => ClassItem::NotDigit,
                    'w' => ClassItem::Word,
                    'W' => ClassItem::NotWord,
                    's' => ClassItem::Space,
                    'S' => ClassItem::NotSpace,
                    'n' => ClassItem::Single('\n'),
                    't' => ClassItem::Single('\t'),
                    'r' => ClassItem::Single('\r'),
                    other => ClassItem::Single(other),
                });
                continue;
            }
            // Range a-z?
            match (self.peek_at(1), self.peek_at(2)) {
                (Some('-'), Some(hi)) if hi != ']' => {
                    self.pos = self.pos.saturating_add(3);
                    items.push(ClassItem::Range(c, hi));
                }
                _ => {
                    self.bump();
                    items.push(ClassItem::Single(c));
                }
            }
        }
        Err(invalid())
    }
}

fn escape_atom(c: char) -> Ast {
    match c {
        'd' => Ast::Class(std::rc::Rc::from([ClassItem::Digit]), false),
        'D' => Ast::Class(std::rc::Rc::from([ClassItem::Digit]), true),
        'w' => Ast::Class(std::rc::Rc::from([ClassItem::Word]), false),
        'W' => Ast::Class(std::rc::Rc::from([ClassItem::Word]), true),
        's' => Ast::Class(std::rc::Rc::from([ClassItem::Space]), false),
        'S' => Ast::Class(std::rc::Rc::from([ClassItem::Space]), true),
        'n' => Ast::Char('\n'),
        't' => Ast::Char('\t'),
        'r' => Ast::Char('\r'),
        other => Ast::Char(other),
    }
}

#[cfg(test)]
mod tests;
