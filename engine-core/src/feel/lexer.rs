//! The FEEL tokenizer.

use super::error::FeelError;

#[derive(Clone, Debug, PartialEq)]
pub enum Tok {
    Num(f64, bool), // value, is_integer
    Str(String),
    At(String), // @"…" temporal literal
    Ident(String),
    Plus,
    Minus,
    Star,
    Slash,
    Power,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    LParen,
    RParen,
    LBracket,
    RBracket,
    LBrace,
    RBrace,
    Dot,
    DotDot,
    Comma,
    Colon,
}

pub fn tokenize(src: &str) -> Result<Vec<Tok>, FeelError> {
    // Every FEEL entry point lexes first, before the evaluation budget
    // exists: bound the source by the element budget here, once, so no
    // caller can skip it (#2390).
    super::eval::check_source_len(src)?;
    let chars: Vec<char> = src.chars().collect();
    let mut tokens = Vec::new();
    let mut i = 0;
    while let Some(&c) = chars.get(i) {
        match c {
            c if c.is_whitespace() => i = i.saturating_add(1),
            '+' => {
                tokens.push(Tok::Plus);
                i = i.saturating_add(1);
            }
            '-' => {
                tokens.push(Tok::Minus);
                i = i.saturating_add(1);
            }
            '*' => {
                if chars.get(i.saturating_add(1)) == Some(&'*') {
                    tokens.push(Tok::Power);
                    i = i.saturating_add(2);
                } else {
                    tokens.push(Tok::Star);
                    i = i.saturating_add(1);
                }
            }
            '/' => {
                tokens.push(Tok::Slash);
                i = i.saturating_add(1);
            }
            '(' => {
                tokens.push(Tok::LParen);
                i = i.saturating_add(1);
            }
            ')' => {
                tokens.push(Tok::RParen);
                i = i.saturating_add(1);
            }
            '[' => {
                tokens.push(Tok::LBracket);
                i = i.saturating_add(1);
            }
            ']' => {
                tokens.push(Tok::RBracket);
                i = i.saturating_add(1);
            }
            '{' => {
                tokens.push(Tok::LBrace);
                i = i.saturating_add(1);
            }
            '}' => {
                tokens.push(Tok::RBrace);
                i = i.saturating_add(1);
            }
            ',' => {
                tokens.push(Tok::Comma);
                i = i.saturating_add(1);
            }
            ':' => {
                tokens.push(Tok::Colon);
                i = i.saturating_add(1);
            }
            '.' => {
                if chars.get(i.saturating_add(1)) == Some(&'.') {
                    tokens.push(Tok::DotDot);
                    i = i.saturating_add(2);
                } else {
                    tokens.push(Tok::Dot);
                    i = i.saturating_add(1);
                }
            }
            '=' => {
                // Accept both `=` and `==` as equality.
                if chars.get(i.saturating_add(1)) == Some(&'=') {
                    i = i.saturating_add(2);
                } else {
                    i = i.saturating_add(1);
                }
                tokens.push(Tok::Eq);
            }
            '!' => {
                if chars.get(i.saturating_add(1)) == Some(&'=') {
                    tokens.push(Tok::Ne);
                    i = i.saturating_add(2);
                } else {
                    return Err(FeelError("unexpected '!'".to_string()));
                }
            }
            '<' => {
                if chars.get(i.saturating_add(1)) == Some(&'=') {
                    tokens.push(Tok::Le);
                    i = i.saturating_add(2);
                } else {
                    tokens.push(Tok::Lt);
                    i = i.saturating_add(1);
                }
            }
            '>' => {
                if chars.get(i.saturating_add(1)) == Some(&'=') {
                    tokens.push(Tok::Ge);
                    i = i.saturating_add(2);
                } else {
                    tokens.push(Tok::Gt);
                    i = i.saturating_add(1);
                }
            }
            '@' => {
                let q = chars.get(i.saturating_add(1)).copied();
                match q {
                    Some(qc @ ('"' | '\'')) => {
                        let (s, next) = lex_string(&chars, i.saturating_add(1), qc)?;
                        tokens.push(Tok::At(s));
                        i = next;
                    }
                    _ => {
                        return Err(FeelError("expected a string after '@'".to_string()));
                    }
                }
            }
            '"' | '\'' => {
                let (s, next) = lex_string(&chars, i, c)?;
                tokens.push(Tok::Str(s));
                i = next;
            }
            c if c.is_ascii_digit() => {
                let (tok, next) = lex_number(&chars, i)?;
                tokens.push(tok);
                i = next;
            }
            c if is_ident_start(c) => {
                let start = i;
                i = i.saturating_add(1);
                while chars.get(i).is_some_and(|&c| is_ident_part(c)) {
                    i = i.saturating_add(1);
                }
                tokens.push(Tok::Ident(span(&chars, start, i)));
            }
            other => return Err(FeelError(format!("unexpected character '{other}'"))),
        }
    }
    Ok(tokens)
}

fn is_ident_start(c: char) -> bool {
    c.is_alphabetic() || c == '_'
}

fn is_ident_part(c: char) -> bool {
    c.is_alphanumeric() || c == '_'
}

fn lex_string(chars: &[char], start: usize, quote: char) -> Result<(String, usize), FeelError> {
    let mut s = String::new();
    let mut i = start.saturating_add(1);
    while let Some(&c) = chars.get(i) {
        if c == quote {
            return Ok((s, i.saturating_add(1)));
        }
        if c == '\\' {
            i = i.saturating_add(1);
            match chars.get(i) {
                Some('"') => s.push('"'),
                Some('\'') => s.push('\''),
                Some('\\') => s.push('\\'),
                Some('n') => s.push('\n'),
                Some('r') => s.push('\r'),
                Some('t') => s.push('\t'),
                Some('b') => s.push('\u{8}'),
                Some('f') => s.push('\u{c}'),
                // feel-scala's `translateEscapes` leaves any other sequence
                // untouched, so regex classes like `\s` / `\d` keep their
                // backslash (#4131).
                Some(other) => {
                    s.push('\\');
                    s.push(*other);
                }
                None => return Err(FeelError("unterminated string escape".to_string())),
            }
            i = i.saturating_add(1);
        } else {
            s.push(c);
            i = i.saturating_add(1);
        }
    }
    Err(FeelError("unterminated string".to_string()))
}

fn lex_number(chars: &[char], start: usize) -> Result<(Tok, usize), FeelError> {
    let mut i = start;
    while chars.get(i).is_some_and(char::is_ascii_digit) {
        i = i.saturating_add(1);
    }
    let mut is_int = true;
    if chars.get(i) == Some(&'.')
        && chars
            .get(i.saturating_add(1))
            .is_some_and(char::is_ascii_digit)
    {
        is_int = false;
        i = i.saturating_add(1);
        while chars.get(i).is_some_and(char::is_ascii_digit) {
            i = i.saturating_add(1);
        }
    }
    let text = span(chars, start, i);
    let value: f64 = text
        .parse()
        .map_err(|_| FeelError(format!("invalid number '{text}'")))?;
    Ok((Tok::Num(value, is_int), i))
}

/// The characters `chars[start..end]` as a string (empty when out of range).
fn span(chars: &[char], start: usize, end: usize) -> String {
    chars.get(start..end).unwrap_or_default().iter().collect()
}
