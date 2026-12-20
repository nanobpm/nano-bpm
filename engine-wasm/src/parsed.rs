//! Parse-once, deploy-many BPMN definitions (#3827).
//!
//! A host that deploys the same model into many [`crate::TestEngine`]s (a test
//! runner spinning up one engine per test) would otherwise re-parse the XML for
//! every engine. [`ParsedDefinitions::parse`] parses a BPMN document once and
//! returns a handle that `TestEngine.deployParsed` deploys without re-parsing.
//! Parses are additionally memoised in a per-thread cache keyed by a content
//! hash of the XML (the full text is compared on a hit, so a hash collision can
//! never return another document's definitions).

use std::cell::RefCell;
use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::rc::Rc;

use nanobpmn_engine_core::bpmn::parse_bpmn;
use nanobpmn_engine_core::ProcessDefinition;
use wasm_bindgen::prelude::*;

type CacheEntry = (Rc<str>, Rc<Vec<ProcessDefinition>>);

thread_local! {
    static CACHE: RefCell<HashMap<u64, Vec<CacheEntry>>> = RefCell::new(HashMap::new());
}

fn content_hash(xml: &str) -> u64 {
    let mut h = DefaultHasher::new();
    xml.hash(&mut h);
    h.finish()
}

/// Parse `xml`, or return the cached parse of an identical document.
pub(crate) fn parse_cached(xml: &str) -> Result<Rc<Vec<ProcessDefinition>>, String> {
    let key = content_hash(xml);
    let hit = CACHE.with(|c| {
        c.borrow().get(&key).and_then(|bucket| {
            bucket
                .iter()
                .find(|(text, _)| &**text == xml)
                .map(|(_, defs)| Rc::clone(defs))
        })
    });
    if let Some(defs) = hit {
        return Ok(defs);
    }
    let defs = Rc::new(parse_bpmn(xml).map_err(|e| format!("parse error: {e}"))?);
    CACHE.with(|c| {
        c.borrow_mut()
            .entry(key)
            .or_default()
            .push((Rc::from(xml), Rc::clone(&defs)));
    });
    Ok(defs)
}

/// Number of distinct documents in the parse cache (test/diagnostic aid).
#[cfg(test)]
pub(crate) fn cache_len() -> usize {
    CACHE.with(|c| c.borrow().values().map(Vec::len).sum())
}

/// A BPMN document parsed once, deployable into any number of `TestEngine`s
/// via `TestEngine.deployParsed(handle)` without re-parsing.
#[wasm_bindgen]
pub struct ParsedDefinitions {
    pub(crate) defs: Rc<Vec<ProcessDefinition>>,
}

#[wasm_bindgen]
impl ParsedDefinitions {
    /// Parse a BPMN document (memoised by content hash: parsing identical XML
    /// again returns the shared parse). Throws a JS error carrying the parse
    /// failure message.
    pub fn parse(xml: &str) -> Result<ParsedDefinitions, JsValue> {
        Self::parse_inner(xml).map_err(|e| JsValue::from_str(&e))
    }

    /// The BPMN process ids the document defines, as a JSON array string.
    #[wasm_bindgen(js_name = processIds)]
    pub fn process_ids(&self) -> String {
        let ids: Vec<&str> = self.defs.iter().map(|d| d.id.as_str()).collect();
        serde_json::to_string(&ids).unwrap_or_else(|_| "[]".to_owned())
    }

    /// Drop every cached parse (handles already returned stay valid).
    #[wasm_bindgen(js_name = clearCache)]
    pub fn clear_cache() {
        CACHE.with(|c| c.borrow_mut().clear());
    }
}

impl ParsedDefinitions {
    pub(crate) fn parse_inner(xml: &str) -> Result<ParsedDefinitions, String> {
        Ok(ParsedDefinitions {
            defs: parse_cached(xml)?,
        })
    }
}
