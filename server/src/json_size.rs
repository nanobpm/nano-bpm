//! Whether a value's JSON form exceeds a limit, decided without serializing
//! it whenever its unescaped size already does (#4632).
//!
//! Serializing a multi-megabyte value only to measure it scans every byte of
//! its text for escapes. [`unescaped_bytes`] instead walks the value's own
//! `Serialize` impl and takes each string value's length as is, so it costs one
//! step per field, however long the text. Map keys are short ids, and identity's
//! revision keys always hold a NUL separator, so those are measured exactly.
//! Escapes only lengthen the JSON, so the result is a lower bound, and exact
//! when no string value needs escaping.

use std::io;

use serde::Serialize;
use serde::ser::{self, Serializer};

/// How a value was found to exceed the limit, with a lower bound of its
/// JSON size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Oversize {
    /// Its unescaped size alone is over: no string value was scanned.
    Unescaped(usize),
    /// Only its escapes put it over: it was serialized up to the limit.
    Escaped(usize),
}

impl Oversize {
    /// The JSON form is at least this many bytes.
    pub(crate) fn at_least(self) -> usize {
        match self {
            Oversize::Unescaped(n) | Oversize::Escaped(n) => n,
        }
    }
}

/// `Some` when `value`'s JSON form is larger than `limit` bytes. A value that
/// cannot be serialized counts as oversized (fail closed).
pub(crate) fn oversize<T: Serialize>(value: &T, limit: usize) -> Option<Oversize> {
    // An error here (e.g. an unsupported map key) is left to serde_json.
    let floor = unescaped_bytes(value).unwrap_or(0);
    if floor > limit {
        return Some(Oversize::Unescaped(floor));
    }
    let mut out = Counter {
        bytes: 0,
        limit: Some(limit),
    };
    serde_json::to_writer(&mut out, value)
        .is_err()
        .then(|| Oversize::Escaped(out.bytes.max(limit.saturating_add(1))))
}

/// The size of `value`'s JSON form if none of its string values needed
/// escaping: never more than its real size. Only map keys are scanned.
pub(crate) fn unescaped_bytes<T: Serialize + ?Sized>(value: &T) -> serde_json::Result<usize> {
    let mut out = Unescaped {
        bytes: 0,
        in_key: false,
    };
    value.serialize(&mut out)?;
    Ok(out.bytes)
}

/// Counts what is written, failing once more than `limit` bytes were.
struct Counter {
    bytes: usize,
    limit: Option<usize>,
}

impl io::Write for Counter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.bytes = self.bytes.saturating_add(buf.len());
        if self.limit.is_some_and(|limit| self.bytes > limit) {
            return Err(io::Error::other("over the size limit"));
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The serializer behind [`unescaped_bytes`].
struct Unescaped {
    bytes: usize,
    /// Serializing a map key: JSON quotes a scalar one.
    in_key: bool,
}

impl Unescaped {
    fn add(&mut self, n: usize) {
        self.bytes = self.bytes.saturating_add(n);
    }

    /// Adds the exact size of `v`, as serde_json itself writes it.
    fn exact<T: Serialize>(&mut self, v: T) -> serde_json::Result<()> {
        let mut out = Counter {
            bytes: 0,
            limit: None,
        };
        serde_json::to_writer(&mut out, &v)?;
        self.add(out.bytes);
        Ok(())
    }

    /// A non-text scalar.
    fn scalar<T: Serialize>(&mut self, v: T) -> serde_json::Result<()> {
        if self.in_key {
            self.add(2);
        }
        self.exact(v)
    }

    /// `{"variant":` and the final `}`.
    fn variant(&mut self, variant: &str) {
        self.add(variant.len().saturating_add(5));
    }

    fn compound(&mut self) -> Compound<'_> {
        self.add(2);
        Compound {
            out: self,
            first: true,
        }
    }
}

macro_rules! scalars {
    ($($method:ident: $ty:ty),* $(,)?) => {
        $(fn $method(self, v: $ty) -> serde_json::Result<()> {
            self.scalar(v)
        })*
    };
}

impl<'a> Serializer for &'a mut Unescaped {
    type Ok = ();
    type Error = serde_json::Error;
    type SerializeSeq = Compound<'a>;
    type SerializeTuple = Compound<'a>;
    type SerializeTupleStruct = Compound<'a>;
    type SerializeTupleVariant = Compound<'a>;
    type SerializeMap = Compound<'a>;
    type SerializeStruct = Compound<'a>;
    type SerializeStructVariant = Compound<'a>;

    scalars! {
        serialize_bool: bool,
        serialize_i8: i8,
        serialize_i16: i16,
        serialize_i32: i32,
        serialize_i64: i64,
        serialize_i128: i128,
        serialize_u8: u8,
        serialize_u16: u16,
        serialize_u32: u32,
        serialize_u64: u64,
        serialize_u128: u128,
        serialize_f32: f32,
        serialize_f64: f64,
    }

    fn serialize_char(self, v: char) -> serde_json::Result<()> {
        self.serialize_str(v.encode_utf8(&mut [0; 4]))
    }

    fn serialize_str(self, v: &str) -> serde_json::Result<()> {
        if self.in_key {
            return self.exact(v);
        }
        self.add(v.len().saturating_add(2));
        Ok(())
    }

    /// serde_json writes bytes as an array of numbers.
    fn serialize_bytes(self, v: &[u8]) -> serde_json::Result<()> {
        self.scalar(v)
    }

    fn serialize_none(self) -> serde_json::Result<()> {
        self.serialize_unit()
    }

    fn serialize_some<T: Serialize + ?Sized>(self, v: &T) -> serde_json::Result<()> {
        v.serialize(self)
    }

    fn serialize_unit(self) -> serde_json::Result<()> {
        self.scalar(())
    }

    fn serialize_unit_struct(self, _: &'static str) -> serde_json::Result<()> {
        self.serialize_unit()
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> serde_json::Result<()> {
        self.serialize_str(variant)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        v: &T,
    ) -> serde_json::Result<()> {
        v.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        v: &T,
    ) -> serde_json::Result<()> {
        self.variant(variant);
        v.serialize(self)
    }

    fn serialize_seq(self, _: Option<usize>) -> serde_json::Result<Compound<'a>> {
        Ok(self.compound())
    }

    fn serialize_tuple(self, _: usize) -> serde_json::Result<Compound<'a>> {
        Ok(self.compound())
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> serde_json::Result<Compound<'a>> {
        Ok(self.compound())
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> serde_json::Result<Compound<'a>> {
        self.variant(variant);
        Ok(self.compound())
    }

    fn serialize_map(self, _: Option<usize>) -> serde_json::Result<Compound<'a>> {
        Ok(self.compound())
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> serde_json::Result<Compound<'a>> {
        Ok(self.compound())
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        _: usize,
    ) -> serde_json::Result<Compound<'a>> {
        self.variant(variant);
        Ok(self.compound())
    }
}

/// An open array or object, its brackets already counted.
struct Compound<'a> {
    out: &'a mut Unescaped,
    first: bool,
}

impl Compound<'_> {
    fn separator(&mut self) {
        if !std::mem::take(&mut self.first) {
            self.out.add(1);
        }
    }

    fn element<T: Serialize + ?Sized>(&mut self, v: &T) -> serde_json::Result<()> {
        self.separator();
        v.serialize(&mut *self.out)
    }

    fn field<T: Serialize + ?Sized>(&mut self, key: &str, v: &T) -> serde_json::Result<()> {
        self.separator();
        self.out.add(key.len().saturating_add(3));
        v.serialize(&mut *self.out)
    }
}

macro_rules! arrays {
    ($($trait:ident::$method:ident),* $(,)?) => {
        $(impl ser::$trait for Compound<'_> {
            type Ok = ();
            type Error = serde_json::Error;
            fn $method<T: Serialize + ?Sized>(&mut self, v: &T) -> serde_json::Result<()> {
                self.element(v)
            }
            fn end(self) -> serde_json::Result<()> {
                Ok(())
            }
        })*
    };
}

arrays! {
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field,
}

macro_rules! structs {
    ($($trait:ident),* $(,)?) => {
        $(impl ser::$trait for Compound<'_> {
            type Ok = ();
            type Error = serde_json::Error;
            fn serialize_field<T: Serialize + ?Sized>(
                &mut self,
                key: &'static str,
                v: &T,
            ) -> serde_json::Result<()> {
                self.field(key, v)
            }
            fn end(self) -> serde_json::Result<()> {
                Ok(())
            }
        })*
    };
}

structs!(SerializeStruct, SerializeStructVariant);

impl ser::SerializeMap for Compound<'_> {
    type Ok = ();
    type Error = serde_json::Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> serde_json::Result<()> {
        self.separator();
        self.out.in_key = true;
        let done = key.serialize(&mut *self.out);
        self.out.in_key = false;
        done
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, v: &T) -> serde_json::Result<()> {
        self.out.add(1);
        v.serialize(&mut *self.out)
    }

    fn end(self) -> serde_json::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[derive(Serialize)]
    struct Unit;
    #[derive(Serialize)]
    struct Newtype(u8);
    #[derive(Serialize)]
    struct Tuple(i64, f64);
    #[derive(Serialize)]
    enum Shape {
        Unit,
        Newtype(u8),
        Tuple(u8, bool),
        Struct { a: char, b: Option<u8> },
    }

    /// Every serde shape, holding `text` wherever text can appear.
    #[derive(Serialize)]
    struct Shapes {
        text: String,
        texts: Vec<String>,
        by_text: BTreeMap<String, u8>,
        by_number: BTreeMap<i32, String>,
        empty_seq: Vec<u8>,
        empty_map: BTreeMap<String, u8>,
        scalars: (bool, i8, u64, f32, Option<u8>, Option<u8>, ()),
        unit: Unit,
        newtype: Newtype,
        tuple: Tuple,
        shapes: Vec<Shape>,
        #[serde(skip_serializing_if = "Option::is_none")]
        skipped: Option<u8>,
    }

    fn shapes(text: &str) -> Shapes {
        Shapes {
            text: text.into(),
            texts: vec![text.into(), String::new(), text.into()],
            by_text: [(text.to_string(), 1), ("other".to_string(), 200)].into(),
            by_number: [(-1, text.to_string()), (20, String::new())].into(),
            empty_seq: Vec::new(),
            empty_map: BTreeMap::new(),
            scalars: (true, -8, u64::MAX, 1.5, None, Some(3), ()),
            unit: Unit,
            newtype: Newtype(9),
            tuple: Tuple(i64::MIN, 1e300),
            shapes: vec![
                Shape::Unit,
                Shape::Newtype(1),
                Shape::Tuple(2, false),
                Shape::Struct { a: 'é', b: None },
            ],
            skipped: None,
        }
    }

    fn json_bytes<T: Serialize>(value: &T) -> usize {
        serde_json::to_vec(value).unwrap().len()
    }

    /// Without escapes the walk agrees with serde_json byte for byte, so it
    /// cannot refuse a value that fits.
    #[test]
    fn unescaped_size_is_exact_without_escapes() {
        for text in ["", "plain", "nön-äscii ✓"] {
            let value = shapes(text);
            assert_eq!(unescaped_bytes(&value).unwrap(), json_bytes(&value));
        }
    }

    /// Keys are measured with their escapes (identity's revision keys hold a
    /// NUL), so they never leave a size undecided.
    #[test]
    fn map_keys_are_measured_exactly() {
        let keys: BTreeMap<&str, u8> = [("group\0eng", 1), ("\"", 2)].into();
        assert_eq!(unescaped_bytes(&keys).unwrap(), json_bytes(&keys));
    }

    /// Escapes only ever make the real JSON larger.
    #[test]
    fn unescaped_size_is_a_lower_bound_with_escapes() {
        for text in ["\n", "\"\\", "\0\u{1f}", "a\tb"] {
            let value = shapes(text);
            assert!(unescaped_bytes(&value).unwrap() < json_bytes(&value));
        }
    }

    /// The verdict is exact at the boundary, and names whether text had to
    /// be scanned for it.
    #[test]
    fn oversize_is_exact_at_the_limit() {
        let plain = shapes("plain");
        let size = json_bytes(&plain);
        assert_eq!(oversize(&plain, size), None);
        assert_eq!(
            oversize(&plain, size - 1),
            Some(Oversize::Unescaped(size)),
            "decided without scanning the text"
        );

        let escaped = shapes("\n\n");
        let size = json_bytes(&escaped);
        assert_eq!(oversize(&escaped, size), None);
        let over = oversize(&escaped, size - 1).expect("one byte over");
        assert!(matches!(over, Oversize::Escaped(_)), "{over:?}");
        assert!(over.at_least() >= size && over.at_least() <= size + 1);
    }
}
