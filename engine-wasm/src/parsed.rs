//! Parse-once, deploy-many BPMN and DMN definitions (#3827, #4069).
//!
//! A host that deploys the same model into many [`crate::TestEngine`]s (a test
//! runner spinning up one engine per test) would otherwise re-parse the XML for
//! every engine. [`ParsedDefinitions::parse`] parses a BPMN or DMN document once and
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
use nanobpmn_engine_core::dmn::{parse_dmn, DecisionRequirementsGraph};
use nanobpmn_engine_core::ProcessDefinition;
use wasm_bindgen::prelude::*;

/// A deployable resource, parsed: BPMN process definitions or a DMN
/// decision-requirements graph.
#[derive(Clone, Debug)]
pub(crate) enum ParsedResource {
    Bpmn(Vec<ProcessDefinition>),
    Dmn(DecisionRequirementsGraph),
}

/// Parse a deployable XML resource: BPMN first (the common case), then DMN. A
/// DMN document carries no BPMN `<process>`, so it fails the BPMN parse and
/// falls back to the DMN parser. When neither accepts it, the error is the one
/// for the format the document most resembles. The single routing used by both
/// `TestEngine.deploy` and `ParsedDefinitions.parse`, so they cannot drift.
pub(crate) fn parse_resource(xml: &str) -> Result<ParsedResource, String> {
    match parse_bpmn(xml) {
        Ok(defs) => Ok(ParsedResource::Bpmn(defs)),
        Err(bpmn_err) => match parse_dmn(xml) {
            Ok(drg) => Ok(ParsedResource::Dmn(drg)),
            Err(dmn_err) => {
                if crate::resource_looks_like_dmn(xml) {
                    Err(format!("parse error: {dmn_err}"))
                } else {
                    Err(format!("parse error: {bpmn_err}"))
                }
            }
        },
    }
}

type CacheEntry = (Rc<str>, Rc<ParsedResource>);

thread_local! {
    static CACHE: RefCell<HashMap<u64, Vec<CacheEntry>>> = RefCell::new(HashMap::new());
}

fn content_hash(xml: &str) -> u64 {
    let mut h = DefaultHasher::new();
    xml.hash(&mut h);
    h.finish()
}

/// Parse `xml`, or return the cached parse of an identical document.
pub(crate) fn parse_cached(xml: &str) -> Result<Rc<ParsedResource>, String> {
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
    let defs = Rc::new(parse_resource(xml)?);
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

/// A BPMN or DMN document parsed once, deployable into any number of `TestEngine`s
/// via `TestEngine.deployParsed(handle)` without re-parsing.
#[wasm_bindgen]
#[derive(Debug)]
pub struct ParsedDefinitions {
    pub(crate) defs: Rc<ParsedResource>,
}

#[wasm_bindgen]
impl ParsedDefinitions {
    /// Parse a BPMN or DMN document (memoised by content hash: parsing identical XML
    /// again returns the shared parse). Throws a JS error carrying the parse
    /// failure message.
    pub fn parse(xml: &str) -> Result<ParsedDefinitions, JsValue> {
        Self::parse_inner(xml).map_err(|e| JsValue::from_str(&e))
    }

    /// The BPMN process ids the document defines, as a JSON array string
    /// (`[]` for a DMN document).
    #[wasm_bindgen(js_name = processIds)]
    pub fn process_ids(&self) -> String {
        let ids: Vec<&str> = match self.defs.as_ref() {
            ParsedResource::Bpmn(defs) => defs.iter().map(|d| d.id.as_str()).collect(),
            ParsedResource::Dmn(_) => Vec::new(),
        };
        serde_json::to_string(&ids).unwrap_or_else(|_| "[]".to_owned())
    }

    /// The DMN decision ids the document defines, as a JSON array string
    /// (`[]` for a BPMN document).
    #[wasm_bindgen(js_name = decisionIds)]
    pub fn decision_ids(&self) -> String {
        let ids: Vec<&str> = match self.defs.as_ref() {
            ParsedResource::Bpmn(_) => Vec::new(),
            ParsedResource::Dmn(drg) => drg.decisions.iter().map(|d| d.id.as_str()).collect(),
        };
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
