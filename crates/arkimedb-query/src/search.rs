//! Top-level search execution: filter → sort/pagination → hydrate hits.

use std::sync::Arc;
use serde::{Deserialize, Serialize};
use serde_json::Value as J;

use arkimedb_core::Result;
use arkimedb_storage::Collection;

use crate::predicate::compile_es_query;
use crate::aggs::{compile_aggs, run_aggs};

/// Accept usize as either a JSON number or a numeric string (e.g. `"2"`),
/// matching how Elasticsearch tolerates legacy clients that quote sizes.
fn de_usize_lenient<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<usize, D::Error> {
    use serde::de::{self, Visitor};
    use std::fmt;
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = usize;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result { f.write_str("usize or numeric string") }
        fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<usize, E> { Ok(v as usize) }
        fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<usize, E> {
            if v < 0 { Err(E::custom("negative size")) } else { Ok(v as usize) }
        }
        fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<usize, E> {
            if v < 0.0 { Err(E::custom("negative size")) } else { Ok(v as usize) }
        }
        fn visit_str<E: de::Error>(self, s: &str) -> std::result::Result<usize, E> {
            s.trim().parse::<usize>().map_err(|e| E::custom(e))
        }
        fn visit_string<E: de::Error>(self, s: String) -> std::result::Result<usize, E> { self.visit_str(&s) }
    }
    d.deserialize_any(V)
}

#[derive(Debug, Default, Clone)]
pub struct SortSpec {
    pub field: String,
    pub ascending: bool,
    pub missing_last: bool,
}

impl serde::Serialize for SortSpec {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut m = s.serialize_map(Some(1))?;
        m.serialize_entry(&self.field, &serde_json::json!({
            "order": if self.ascending { "asc" } else { "desc" },
            "missing": if self.missing_last { "_last" } else { "_first" },
        }))?;
        m.end()
    }
}

/// Elasticsearch sort clauses take many shapes inside a single array:
///   "field"                                       -> asc
///   { "field": "asc" | "desc" }                   -> direction only
///   { "field": { "order": "asc"|"desc",
///                "missing": "_first"|"_last" } }  -> full form
/// We accept all of them.
impl<'de> serde::Deserialize<'de> for SortSpec {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let v = J::deserialize(d)?;
        sort_from_json(v).map_err(serde::de::Error::custom)
    }
}

fn sort_from_json(v: J) -> std::result::Result<SortSpec, String> {
    match v {
        J::String(field) => Ok(SortSpec { field, ascending: true, missing_last: true }),
        J::Object(map) => {
            // Take first (and only) key/value.
            let (field, spec) = map.into_iter().next()
                .ok_or_else(|| "empty sort object".to_string())?;
            let (ascending, missing_last) = match spec {
                J::String(order) => (order.eq_ignore_ascii_case("asc"), true),
                J::Object(inner) => {
                    let asc = inner.get("order").and_then(|v| v.as_str())
                        .map(|s| s.eq_ignore_ascii_case("asc"))
                        .unwrap_or(true);
                    let missing_last = inner.get("missing").and_then(|v| v.as_str())
                        .map(|s| !s.eq_ignore_ascii_case("_first"))
                        .unwrap_or(true);
                    (asc, missing_last)
                }
                other => return Err(format!("unsupported sort spec value: {other}")),
            };
            Ok(SortSpec { field, ascending, missing_last })
        }
        other => Err(format!("unsupported sort clause: {other}")),
    }
}

/// Elasticsearch `sort` can be either a single clause or an array of clauses.
/// We normalize both to `Vec<SortSpec>`.
#[derive(Debug, Clone, Default)]
pub struct SortClauses(pub Vec<SortSpec>);

impl std::ops::Deref for SortClauses {
    type Target = Vec<SortSpec>;
    fn deref(&self) -> &Vec<SortSpec> { &self.0 }
}

impl serde::Serialize for SortClauses {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        self.0.serialize(s)
    }
}

impl<'de> serde::Deserialize<'de> for SortClauses {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let v = J::deserialize(d)?;
        let specs = match v {
            J::Array(arr) => arr.into_iter().map(sort_from_json)
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(serde::de::Error::custom)?,
            J::Object(m) if m.is_empty() => vec![],
            J::Null => vec![],
            other => vec![sort_from_json(other).map_err(serde::de::Error::custom)?],
        };
        Ok(SortClauses(specs))
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct SearchRequest {
    pub query: Option<J>,
    #[serde(deserialize_with = "de_usize_lenient")]
    pub from: usize,
    #[serde(default = "default_size", deserialize_with = "de_usize_lenient")]
    pub size: usize,
    pub sort: Option<SortClauses>,
    #[serde(alias = "aggregations")]
    pub aggs: Option<J>,
    pub track_total_hits: Option<J>,
    pub _source: Option<J>,
    pub fields: Option<Vec<J>>,
    pub docvalue_fields: Option<Vec<J>>,
    pub stored_fields: Option<Vec<J>>,
    #[serde(default)]
    pub version: bool,
    #[serde(skip)]
    pub _extra: (),
}

impl Default for SearchRequest {
    fn default() -> Self {
        Self {
            query: None,
            from: 0,
            size: default_size(),
            sort: None,
            aggs: None,
            track_total_hits: None,
            _source: None,
            fields: None,
            docvalue_fields: None,
            stored_fields: None,
            version: false,
            _extra: (),
        }
    }
}

fn default_size() -> usize { 10 }

#[derive(Debug, Serialize)]
pub struct Hit {
    pub _index: String,
    pub _id: String,
    pub _version: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub _source: Option<J>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fields: Option<serde_json::Map<String, J>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort: Option<Vec<J>>,
}

#[derive(Debug, Serialize)]
pub struct SearchResponse {
    pub took: u64,
    pub timed_out: bool,
    pub _shards: Shards,
    pub hits: Hits,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aggregations: Option<serde_json::Map<String, J>>,
}

/// Each index searched is one shard.
#[derive(Debug, Serialize)]
pub struct Shards {
    pub total: usize,
    pub successful: usize,
    pub skipped: usize,
    pub failed: usize,
}

#[derive(Debug, Serialize)]
pub struct Hits {
    pub total: TotalHits,
    pub max_score: Option<f64>,
    pub hits: Vec<Hit>,
}

#[derive(Debug, Serialize)]
pub struct TotalHits {
    pub value: u64,
    pub relation: &'static str,
}

pub fn execute(cols: &[Arc<Collection>], req: &SearchRequest) -> Result<SearchResponse> {
    let t0 = std::time::Instant::now();
    let q_json = req.query.clone().unwrap_or_else(|| serde_json::json!({"match_all": {}}));

    // Aggregations (computed over the full matching set, not the page).
    let aggs_result = if let Some(aj) = &req.aggs {
        let spec = compile_aggs(aj)?;
        Some(run_aggs(cols, &q_json, &spec)?)
    } else { None };

    // Fast path: single-key sort on a field that's indexed in every matched
    // collection. Process collections in extremum order and early-stop once
    // we've accumulated from+size hits AND the next collection's extremum
    // cannot beat the current tail.
    let single_sort = req.sort.as_ref().and_then(|s| if s.0.len() == 1 { s.0.first() } else { None });
    let page_end = req.from + req.size;

    if let Some(ss) = single_sort {
        let t_start = std::time::Instant::now();
        // Partition cols into (indexed-on-sort-field) vs (not): unindexed
        // rows are treated as "missing" and go to one end based on missing_last.
        let mut per_col_indexed: Vec<(Arc<Collection>, roaring::RoaringBitmap)> = Vec::new();
        let mut per_col_unindexed: Vec<(Arc<Collection>, roaring::RoaringBitmap)> = Vec::new();
        let mut total: u64 = 0;
        for col in cols {
            // Fast-skip empty collections.
            if col.index.all_fields().is_empty() { continue; }
            let q = compile_es_query(&q_json, col)?;
            // No reindex_lock here: stale reads during bulk indexing are
            // acceptable (ES semantics — data before last refresh may not
            // appear in search). Individual postings structures are guarded
            // by their own per-map RwLocks.
            let bm = q.eval(col)?;
            total += bm.len();
            if bm.is_empty() { continue; }
            if col.index.field_type(&ss.field).is_some() {
                per_col_indexed.push((col.clone(), bm));
            } else {
                per_col_unindexed.push((col.clone(), bm));
            }
        }
        let _t_eval = t_start.elapsed();

        if !per_col_indexed.is_empty() || !per_col_unindexed.is_empty() {
            // Build sort_cache + sort_range for the field in each indexed col.
            let mut per_col_info: Vec<(Arc<Collection>, roaring::RoaringBitmap,
                                      Arc<ahash::AHashMap<u32, arkimedb_core::Scalar>>,
                                      arkimedb_core::Scalar, arkimedb_core::Scalar)> =
                Vec::with_capacity(per_col_indexed.len());
            for (col, bm) in per_col_indexed.into_iter() {
                let (map, min, max) = build_sort_cache(&col, &ss.field);
                per_col_info.push((col, bm, map, min, max));
            }

            // Ordering across cols no longer needed: we take the top page_end
            // from each and globally merge-sort afterwards.

            let mut out_hits: Vec<(Arc<Collection>, u32, Option<arkimedb_core::Scalar>)> = Vec::new();

            // Take top page_end per collection (locally sorted), accumulate,
            // then globally sort. Correct regardless of whether per-col
            // extremum ordering is exact over the filtered subset.
            for (col, bm, map, _min, _max) in per_col_info.iter() {
                let mut local: Vec<(u32, Option<arkimedb_core::Scalar>)> = bm.iter()
                    .map(|r| (r, map.get(&r).cloned())).collect();
                local.sort_by(|a, b| cmp_scalar_opt(a.1.as_ref(), b.1.as_ref(), ss.missing_last, ss.ascending));
                local.truncate(page_end);
                for (r, sc) in local { out_hits.push((col.clone(), r, sc)); }
            }
            // Unindexed cols contribute rows with `None` sort values; they
            // sort to first/last based on missing_last. Cap per-col too.
            for (col, bm) in &per_col_unindexed {
                let mut cnt = 0usize;
                for r in bm.iter() {
                    if cnt >= page_end { break; }
                    out_hits.push((col.clone(), r, None));
                    cnt += 1;
                }
            }
            // Global merge-sort of the per-collection tops.
            out_hits.sort_by(|a, b| cmp_scalar_opt(a.2.as_ref(), b.2.as_ref(), ss.missing_last, ss.ascending));

            // Pagination.
            let end = page_end.min(out_hits.len());
            let start = req.from.min(end);
            let slice_hits: Vec<(Arc<Collection>, u32)> = out_hits[start..end].iter()
                .map(|(c, r, _)| (c.clone(), *r)).collect();

            return hydrate_and_respond(cols, req, t0, slice_hits, total, aggs_result);
        }

        // Fall through to the generic slow path on truly empty case.
    }

    // Generic path: filter all, sort all, slice.
    let mut all_hits: Vec<(Arc<Collection>, u32)> = Vec::new();
    let mut total: u64 = 0;
    for col in cols {
        let q = compile_es_query(&q_json, col)?;
        // Search never blocks on the reindex_lock; see note in the fast path.
        let bm = q.eval(col)?;
        total += bm.len();
        for r in bm.iter() { all_hits.push((col.clone(), r)); }
    }

    if let Some(sort) = &req.sort {
        sort_hits(&mut all_hits, &sort.0)?;
    }

    let end = (req.from + req.size).min(all_hits.len());
    let start = req.from.min(end);
    let slice: Vec<(Arc<Collection>, u32)> = all_hits[start..end].to_vec();

    hydrate_and_respond(cols, req, t0, slice, total, aggs_result)
}

/// Build (or fetch from cache) the row->Scalar map and (min, max) range
/// for `field` on `col`. The per-collection sort_cache/sort_range are
/// cleared on any write to the collection.
pub fn build_sort_cache(col: &Arc<Collection>, field: &str)
    -> (Arc<ahash::AHashMap<u32, arkimedb_core::Scalar>>, arkimedb_core::Scalar, arkimedb_core::Scalar)
{
    if let Some(m) = col.sort_cache.read().get(field) {
        if let Some((lo, hi)) = col.sort_range.read().get(field) {
            return (m.clone(), lo.clone(), hi.clone());
        }
    }
    let gen = col.sort_gen();
    let (arc, lo, hi) = scan_sort_values(col, field);
    col.cache_sort(field, gen, arc.clone(), Some((lo.clone(), hi.clone())));
    (arc, lo, hi)
}

fn scan_sort_values(col: &Arc<Collection>, field: &str)
    -> (Arc<ahash::AHashMap<u32, arkimedb_core::Scalar>>, arkimedb_core::Scalar, arkimedb_core::Scalar)
{
    let mut m: ahash::AHashMap<u32, arkimedb_core::Scalar> = ahash::AHashMap::new();
    let mut lo: Option<arkimedb_core::Scalar> = None;
    let mut hi: Option<arkimedb_core::Scalar> = None;
    col.index.for_each_value(field, |sc, bm| {
        if bm.is_empty() { return; }
        match &lo { None => lo = Some(sc.clone()), Some(cur) => if cmp_scalar(sc, cur).is_lt() { lo = Some(sc.clone()); } }
        match &hi { None => hi = Some(sc.clone()), Some(cur) => if cmp_scalar(sc, cur).is_gt() { hi = Some(sc.clone()); } }
        for r in bm.iter() { m.entry(r).or_insert_with(|| sc.clone()); }
    });
    let lo = lo.unwrap_or(arkimedb_core::Scalar::Null);
    let hi = hi.unwrap_or(arkimedb_core::Scalar::Null);
    (Arc::new(m), lo, hi)
}

fn hydrate_and_respond(
    cols: &[Arc<Collection>],
    req: &SearchRequest,
    t0: std::time::Instant,
    slice_hits: Vec<(Arc<Collection>, u32)>,
    total: u64,
    aggs_result: Option<crate::aggs::AggResult>,
) -> Result<SearchResponse> {
    let slice = slice_hits.as_slice();

    // Hydrate. Group hits by collection and batch-load via a single read tx
    // per collection to avoid `begin_read()` * 2 per hit.
    let mut hits: Vec<Hit> = (0..slice.len()).map(|_| Hit {
        _index: String::new(), _id: String::new(), _version: 1,
        _source: None, fields: None, sort: None,
    }).collect();
    // Collect requested field names (stringified) from fields / docvalue_fields / stored_fields.
    let field_names: Vec<String> = collect_field_names(req);
    let want_fields = !field_names.is_empty();
    let source_enabled = !matches!(&req._source, Some(J::Bool(false)));
    let sort_clauses: &[SortSpec] = req.sort.as_ref().map(|s| s.0.as_slice()).unwrap_or(&[]);
    let want_sort_vals = !sort_clauses.is_empty();
    let want_raw = want_fields || source_enabled || want_sort_vals;

    // Group slice indices by collection (preserving original order on emit).
    let mut by_col: ahash::AHashMap<*const Collection, (Arc<Collection>, Vec<usize>)> = ahash::AHashMap::new();
    for (i, (col, _)) in slice.iter().enumerate() {
        by_col.entry(Arc::as_ptr(col)).or_insert_with(|| (col.clone(), Vec::new())).1.push(i);
    }
    for (_, (col, idxs)) in by_col {
        let rows: Vec<u32> = idxs.iter().map(|&i| slice[i].1).collect();
        let loaded = col.hydrate_rows(&rows, true, want_raw)?;
        let versions: Option<Vec<u64>> = if req.version {
            Some(col.versions_for_rows(&rows)?)
        } else { None };
        let schema_guard = if want_fields { Some(col.schema.read()) } else { None };
        for (k, &slot) in idxs.iter().enumerate() {
            let (id_opt, raw_opt) = loaded[k].clone();
            let id = id_opt.unwrap_or_default();
            let full: J = match raw_opt {
                Some(b) if !b.is_empty() => serde_json::from_slice(&b)?,
                _ => J::Null,
            };
            let source_val = if source_enabled {
                let mut s = full.clone();
                if let Some(inc) = &req._source { apply_source_filter(&mut s, inc); }
                Some(s)
            } else { None };

            let fields_val = if want_fields {
                let mut m = serde_json::Map::new();
                let schema = schema_guard.as_ref().unwrap();
                // Expand wildcard field names (e.g., "*" or "foo.*") against
                // the leaf paths actually present in the document.
                let mut expanded: Vec<String> = Vec::with_capacity(field_names.len());
                let mut has_wild = false;
                for n in &field_names {
                    if n.contains('*') { has_wild = true; break; }
                }
                let leaves: Vec<String> = if has_wild {
                    let mut v = Vec::new();
                    collect_leaf_paths(&full, String::new(), &mut v);
                    // Each object in an array gives the same paths
                    let mut seen = std::collections::HashSet::new();
                    v.retain(|p| seen.insert(p.clone()));
                    v
                } else { Vec::new() };
                for name in &field_names {
                    if name.contains('*') {
                        for leaf in &leaves {
                            if glob_match(name, leaf) && !expanded.iter().any(|e| e == leaf) {
                                expanded.push(leaf.clone());
                            }
                        }
                    } else if !expanded.iter().any(|e| e == name) {
                        expanded.push(name.clone());
                    }
                }
                for name in &expanded {
                    if let Some(v) = extract_dotted(&full, name) {
                        let mut arr = match v {
                            J::Array(a) => a,
                            other => vec![other],
                        };
                        if matches!(
                            schema.fields.get(name),
                            Some(arkimedb_core::FieldType::Timestamp)
                        ) {
                            for e in arr.iter_mut() {
                                if let Some(s) = format_date_field(e) {
                                    *e = J::String(s);
                                }
                            }
                        }
                        // Only sort/dedupe values that ES would return from
                        // doc_values (keyword/numeric scalar single-valued
                        // fields). Preserve source order for list-valued
                        // Arkime fields like packetPos/packetLen where element
                        // ordering is semantically significant. Since we don't
                        // track doc_values:false explicitly, be conservative:
                        // don't sort/dedup numeric arrays (they're almost
                        // always ordered lists in Arkime), and only sort/dedup
                        // string/bool arrays.
                        let all_num = arr.iter().all(|v| v.is_number());
                        if !all_num {
                            sort_dedup_field_values(&mut arr);
                        }
                        m.insert(name.clone(), J::Array(arr));
                    }
                }
                Some(m)
            } else { None };

            let sort_val = if want_sort_vals {
                let mut sv: Vec<J> = Vec::with_capacity(sort_clauses.len());
                for s in sort_clauses {
                    let v = extract_dotted(&full, &s.field).unwrap_or(J::Null);
                    // ES returns a single scalar per sort key (the min/max of the field).
                    let scalar = match v {
                        J::Array(mut a) if !a.is_empty() => a.swap_remove(0),
                        other => other,
                    };
                    sv.push(scalar);
                }
                Some(sv)
            } else { None };

            hits[slot] = Hit {
                _index: col.name.clone(),
                _id: id,
                _version: versions.as_ref().map(|v| v[k]).unwrap_or(1),
                _source: source_val,
                fields: fields_val,
                sort: sort_val,
            };
        }
    }

    Ok(SearchResponse {
        took: t0.elapsed().as_millis() as u64,
        timed_out: false,
        _shards: Shards { total: cols.len(), successful: cols.len(), skipped: 0, failed: 0 },
        hits: Hits {
            total: TotalHits { value: total, relation: "eq" },
            max_score: None,
            hits,
        },
        aggregations: aggs_result.map(|r| r.into_json_map()),
    })
}

fn sort_dedup_field_values(arr: &mut Vec<J>) {
    // ES's `fields` API returns docValues: scalars deduped and sorted in natural
    // value order (numeric by value, strings by Unicode). Only sort if all values
    // are comparable primitives (all numbers, or all strings, or all bools).
    if arr.len() < 2 { return; }
    let all_num = arr.iter().all(|v| v.is_number());
    let all_str = arr.iter().all(|v| v.is_string());
    let all_bool = arr.iter().all(|v| v.is_boolean());
    if all_num {
        arr.sort_by(|a, b| {
            let af = a.as_f64().unwrap_or(f64::NAN);
            let bf = b.as_f64().unwrap_or(f64::NAN);
            af.partial_cmp(&bf).unwrap_or(std::cmp::Ordering::Equal)
        });
        arr.dedup_by(|a, b| a.as_f64() == b.as_f64());
    } else if all_str {
        arr.sort_by(|a, b| a.as_str().unwrap_or("").cmp(b.as_str().unwrap_or("")));
        arr.dedup_by(|a, b| a.as_str() == b.as_str());
    } else if all_bool {
        arr.sort_by_key(|v| v.as_bool().unwrap_or(false));
        arr.dedup_by(|a, b| a.as_bool() == b.as_bool());
    }
}

fn apply_source_filter(src: &mut J, spec: &J) {
    // _source:false → null; _source:true → keep all;
    // _source:"a.b" or ["a","a.b",...] → keep those paths (ES dot-notation:
    // "a" keeps the whole a subtree, "a.b" keeps only a.b, descending into
    // arrays of objects); {"includes":[...],"excludes":[...]} form is also
    // accepted, excludes applied after includes like ES.
    match spec {
        J::Bool(false) => { *src = J::Null; }
        J::Bool(true) => {}
        J::String(s) => {
            apply_source_filter(src, &J::Array(vec![J::String(s.clone())]));
        }
        J::Array(list) => {
            let paths: Vec<Vec<&str>> = list.iter()
                .filter_map(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .map(|s| s.split('.').collect())
                .collect();
            if paths.is_empty() { return; }
            let mut out = J::Object(serde_json::Map::new());
            for p in &paths { project_source_path(src, p, &mut out); }
            *src = out;
        }
        J::Object(o) => {
            if let Some(inc) = o.get("includes") { apply_source_filter(src, inc); }
            let excludes: Vec<&str> = match o.get("excludes") {
                Some(J::String(s)) => vec![s.as_str()],
                Some(J::Array(list)) => list.iter().filter_map(|v| v.as_str()).collect(),
                _ => Vec::new(),
            };
            if !excludes.is_empty() { *src = filter_source(src, &[], &excludes); }
        }
        _ => {}
    }
}

/// ES `_source` includes/excludes: patterns match the full dotted path and
/// everything under it (so literal dotted keys match too), `*` matches
/// anything, excludes win.
pub fn filter_source(src: &J, includes: &[&str], excludes: &[&str]) -> J {
    let includes: Vec<&str> = includes.iter().copied().filter(|s| !s.is_empty()).collect();
    let excludes: Vec<&str> = excludes.iter().copied().filter(|s| !s.is_empty()).collect();
    match src {
        J::Object(map) => J::Object(filter_obj(map, "", &includes, &excludes, includes.is_empty())),
        _ => src.clone(),
    }
}

fn filter_obj(map: &serde_json::Map<String, J>, path: &str, inc: &[&str], exc: &[&str], all: bool) -> serde_json::Map<String, J> {
    let mut out = serde_json::Map::new();
    for (k, val) in map {
        let p = if path.is_empty() { k.clone() } else { format!("{path}.{k}") };
        if exc.iter().any(|e| glob_match_path(e, &p)) { continue; }
        let child_all = all || inc.iter().any(|i| glob_match_path(i, &p));
        let deeper = format!("{p}.");
        if !child_all && !inc.iter().any(|i| glob_can_extend(i, &deeper)) { continue; }
        if child_all && !exc.iter().any(|e| glob_can_extend(e, &deeper)) {
            out.insert(k.clone(), val.clone());
            continue;
        }
        // Like ES, a filtered object or array is kept only if it matched or has something left
        let f = match val {
            J::Object(m) => J::Object(filter_obj(m, &p, inc, exc, child_all)),
            J::Array(a) => J::Array(filter_arr(a, &p, inc, exc, child_all)),
            _ => val.clone(),
        };
        let keep = match &f {
            J::Object(m) => child_all || !m.is_empty(),
            J::Array(a) => child_all || !a.is_empty(),
            _ => child_all,
        };
        if keep { out.insert(k.clone(), f); }
    }
    out
}

// Like ES, objects and arrays left empty by filtering are dropped from arrays
fn filter_arr(arr: &[J], path: &str, inc: &[&str], exc: &[&str], all: bool) -> Vec<J> {
    let mut out = Vec::new();
    for v in arr {
        match v {
            J::Object(m) => { let f = filter_obj(m, path, inc, exc, all); if !f.is_empty() { out.push(J::Object(f)); } }
            J::Array(a) => { let f = filter_arr(a, path, inc, exc, all); if !f.is_empty() { out.push(J::Array(f)); } }
            _ => if all { out.push(v.clone()); },
        }
    }
    out
}

// The pattern matches the path itself or any parent of it
fn glob_match_path(p: &str, path: &str) -> bool {
    glob_match(p, path) || path.match_indices('.').any(|(i, _)| glob_match(p, &path[..i]))
}

// Could `p` match some string that starts with `prefix`?
fn glob_can_extend(p: &str, prefix: &str) -> bool {
    match p.split_once('*') {
        None => p.starts_with(prefix),
        Some((head, rest)) => {
            if prefix.len() <= head.len() { return head.starts_with(prefix); }
            let Some(s) = prefix.strip_prefix(head) else { return false; };
            (0..=s.len()).filter(|&i| s.is_char_boundary(i)).any(|i| glob_can_extend(rest, &s[i..]))
        }
    }
}

/// Copy the value(s) at dotted `path` from `src` into `out`, creating
/// intermediate objects and merging with anything already projected.
/// Mirrors ES `_source` include semantics, including descent into arrays of
/// objects (e.g. `dns.answers.ip` projects `ip` from each answer).
fn project_source_path(src: &J, path: &[&str], out: &mut J) {
    if path.is_empty() { return; }
    match src {
        J::Object(smap) => {
            let key = path[0];
            let Some(sval) = smap.get(key) else { return; };
            let J::Object(omap) = out else { return; };
            if path.len() == 1 {
                omap.insert(key.to_string(), sval.clone());
            } else {
                let entry = omap.entry(key.to_string()).or_insert_with(||
                    if sval.is_array() { J::Array(Vec::new()) } else { J::Object(serde_json::Map::new()) });
                project_source_path(sval, &path[1..], entry);
            }
        }
        J::Array(sarr) => {
            let J::Array(oarr) = out else { return; };
            if oarr.len() < sarr.len() {
                oarr.resize(sarr.len(), J::Object(serde_json::Map::new()));
            }
            for (i, sel) in sarr.iter().enumerate() {
                project_source_path(sel, path, &mut oarr[i]);
            }
        }
        _ => {}
    }
}

fn collect_field_names(req: &SearchRequest) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut push = |v: &J| {
        if let Some(s) = v.as_str() { out.push(s.to_string()); return; }
        if let Some(o) = v.as_object() {
            if let Some(f) = o.get("field").and_then(|x| x.as_str()) { out.push(f.to_string()); }
        }
    };
    for list in [&req.fields, &req.docvalue_fields, &req.stored_fields] {
        if let Some(arr) = list { for v in arr { push(v); } }
    }
    out
}

/// Format a date-typed field value for the `fields` projection.
/// ES returns date fields as ISO-8601 strings in `fields`. We accept:
/// - JSON numbers (epoch ms) → format as UTC ISO-8601.
/// - Numeric strings (epoch ms as string) → same.
/// - Already-formatted strings → pass through (no change).
/// Returns `None` if the value is null, non-numeric, or conversion fails,
/// in which case the caller leaves the element untouched.
fn format_date_field(v: &J) -> Option<String> {
    let ms: i64 = match v {
        J::Number(n) => {
            if let Some(i) = n.as_i64() { i }
            else if let Some(f) = n.as_f64() { f as i64 }
            else { return None; }
        }
        J::String(s) => {
            // If it parses as an integer, treat as epoch-ms.
            if let Ok(i) = s.trim().parse::<i64>() { i } else { return None; }
        }
        _ => return None,
    };
    let nanos = (ms as i128).checked_mul(1_000_000)?;
    let dt = time::OffsetDateTime::from_unix_timestamp_nanos(nanos).ok()?;
    dt.format(&time::format_description::well_known::Rfc3339).ok()
}

/// Collect dotted leaf paths from a JSON doc. An array of values is a leaf, so
/// `fields:["*"]` emits e.g. `source.mac` with the full array. An array of objects
/// is descended like ES, so `cert` emits `cert.serial` and not `cert`. Paths can
/// repeat, once for each object in an array.
fn collect_leaf_paths(v: &J, prefix: String, out: &mut Vec<String>) {
    match v {
        J::Object(m) if !m.is_empty() => {
            for (k, child) in m {
                let next = if prefix.is_empty() { k.clone() } else { format!("{}.{}", prefix, k) };
                match child {
                    J::Object(cm) if !cm.is_empty() => collect_leaf_paths(child, next, out),
                    J::Array(a) if a.iter().any(|e| e.is_object()) => {
                        for e in a.iter().filter(|e| !e.is_null()) { collect_leaf_paths(e, next.clone(), out); }
                    }
                    _ => out.push(next),
                }
            }
        }
        _ => {
            if !prefix.is_empty() { out.push(prefix); }
        }
    }
}

/// Simple glob matcher supporting `*` and `?`. Delegates to core.
fn glob_match(pattern: &str, text: &str) -> bool {
    arkimedb_core::schema_glob_match(pattern, text)
}

/// Extract a value from a JSON document by dotted path. Matches ES "fields"
/// behavior for nested objects: `a.b.c` descends through objects; if an
/// intermediate value is an array, each element is descended and results
/// are flattened into a single array.
fn extract_dotted(doc: &J, path: &str) -> Option<J> {
    let parts: Vec<&str> = path.split('.').collect();
    fn walk(v: &J, parts: &[&str]) -> Vec<J> {
        if parts.is_empty() {
            return match v {
                J::Null => Vec::new(),
                // An array inside an array of objects is flattened too
                J::Array(a) if !a.is_empty() => a.iter().flat_map(|e| walk(e, parts)).collect(),
                _ => vec![v.clone()],
            };
        }
        match v {
            J::Object(m) => {
                if let Some(child) = m.get(parts[0]) { walk(child, &parts[1..]) } else { Vec::new() }
            }
            J::Array(a) => a.iter().flat_map(|e| walk(e, parts)).collect(),
            _ => Vec::new(),
        }
    }
    let found = walk(doc, &parts);
    if found.is_empty() { None }
    else if found.len() == 1 { Some(found.into_iter().next().unwrap()) }
    else { Some(J::Array(found)) }
}

fn sort_hits(hits: &mut Vec<(Arc<Collection>, u32)>, sort: &[SortSpec]) -> Result<()> {
    // Build per-collection row_id -> sort_value maps for each sort field
    // by scanning the postings index. Avoids hydrating every hit's full
    // _source just to compare one field.
    let mut col_ids: ahash::AHashMap<*const Collection, usize> = ahash::AHashMap::new();
    let mut by_col: Vec<Arc<Collection>> = Vec::new();
    for (c, _) in hits.iter() {
        let p = Arc::as_ptr(c);
        if !col_ids.contains_key(&p) {
            col_ids.insert(p, by_col.len());
            by_col.push(c.clone());
        }
    }

    // For each (collection, sort field) get a row -> Scalar map, using the
    // per-collection sort_cache. First sort of a field builds it; subsequent
    // sorts reuse. Writes to the collection clear the cache.
    let mut col_field_vals: Vec<Vec<Option<Arc<ahash::AHashMap<u32, arkimedb_core::Scalar>>>>> =
        vec![vec![None; sort.len()]; by_col.len()];
    for (ci, col) in by_col.iter().enumerate() {
        for (si, s) in sort.iter().enumerate() {
            if col.index.field_type(&s.field).is_none() { continue; }
            col_field_vals[ci][si] = Some(build_sort_cache(col, &s.field).0);
        }
    }
    let col_field_indexed: Vec<Vec<bool>> = col_field_vals.iter()
        .map(|v| v.iter().map(|o| o.is_some()).collect())
        .collect();

    // Fallback: hydrate _source only for rows where at least one sort field
    // is NOT in the postings index. Hopefully rare.
    let need_fallback = col_field_indexed.iter().any(|v| v.iter().any(|b| !*b));
    let mut docs: Vec<Option<serde_json::Value>> = vec![None; hits.len()];
    let mut ids: Vec<String> = vec![String::new(); hits.len()];
    if need_fallback {
        let mut by_col_slots: Vec<Vec<(u32, usize)>> = vec![Vec::new(); by_col.len()];
        for (i, (c, rid)) in hits.iter().enumerate() {
            let ci = col_ids[&Arc::as_ptr(c)];
            by_col_slots[ci].push((*rid, i));
        }
        for (ci, col) in by_col.iter().enumerate() {
            let rows: Vec<u32> = by_col_slots[ci].iter().map(|(r, _)| *r).collect();
            let loaded = col.hydrate_rows(&rows, true, true)?;
            for (k, (_, slot)) in by_col_slots[ci].iter().enumerate() {
                let (id_opt, raw_opt) = &loaded[k];
                ids[*slot] = id_opt.clone().unwrap_or_default();
                docs[*slot] = raw_opt.as_ref()
                    .and_then(|b| serde_json::from_slice::<serde_json::Value>(b).ok());
            }
        }
    }

    let mut perm: Vec<usize> = (0..hits.len()).collect();
    perm.sort_by(|&ai, &bi| {
        let (ca, ra) = &hits[ai];
        let (cb, rb) = &hits[bi];
        let cai = col_ids[&Arc::as_ptr(ca)];
        let cbi = col_ids[&Arc::as_ptr(cb)];
        for (si, s) in sort.iter().enumerate() {
            let a_sc = col_field_vals[cai][si].as_ref().and_then(|m| m.get(ra));
            let b_sc = col_field_vals[cbi][si].as_ref().and_then(|m| m.get(rb));
            let ord = if col_field_indexed[cai][si] && col_field_indexed[cbi][si] {
                cmp_scalar_opt(a_sc, b_sc, s.missing_last, s.ascending)
            } else {
                let av = docs[ai].as_ref().and_then(|v| v.get(&s.field));
                let bv = docs[bi].as_ref().and_then(|v| v.get(&s.field));
                cmp_json(av, bv, s.missing_last, s.ascending)
            };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        ids[ai].cmp(&ids[bi])
    });
    let reordered: Vec<(Arc<Collection>, u32)> = perm.into_iter().map(|i| hits[i].clone()).collect();
    *hits = reordered;
    Ok(())
}

/// Orders two sort values the ES way: `missing` places a doc without the
/// field first or last whichever the direction (ES defaults to _last), and
/// only present values are reversed for a descending sort.
fn cmp_scalar_opt(a: Option<&arkimedb_core::Scalar>, b: Option<&arkimedb_core::Scalar>, missing_last: bool, ascending: bool) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (a, b) {
        (None, None) => Equal,
        (None, _) => if missing_last { Greater } else { Less },
        (_, None) => if missing_last { Less } else { Greater },
        (Some(x), Some(y)) => if ascending { cmp_scalar(x, y) } else { cmp_scalar(y, x) },
    }
}

fn cmp_scalar(a: &arkimedb_core::Scalar, b: &arkimedb_core::Scalar) -> std::cmp::Ordering {
    use arkimedb_core::Scalar::*;
    use std::cmp::Ordering::*;
    match (a, b) {
        (I64(x), I64(y)) => x.cmp(y),
        (U64(x), U64(y)) => x.cmp(y),
        (I64(x), U64(y)) => (*x as i128).cmp(&(*y as i128)),
        (U64(x), I64(y)) => (*x as i128).cmp(&(*y as i128)),
        (I64(x), F64(y)) => (*x as f64).partial_cmp(y).unwrap_or(Equal),
        (F64(x), I64(y)) => x.partial_cmp(&(*y as f64)).unwrap_or(Equal),
        (U64(x), F64(y)) => (*x as f64).partial_cmp(y).unwrap_or(Equal),
        (F64(x), U64(y)) => x.partial_cmp(&(*y as f64)).unwrap_or(Equal),
        (F64(x), F64(y)) => x.partial_cmp(y).unwrap_or(Equal),
        (Ts(x), Ts(y)) => x.cmp(y),
        (Ts(x), I64(y)) => x.cmp(y),
        (I64(x), Ts(y)) => x.cmp(y),
        (Ip(x), Ip(y)) => x.cmp(y),
        (Str(x), Str(y)) => x.cmp(y),
        (Bool(x), Bool(y)) => x.cmp(y),
        _ => Equal,
    }
}

/// cmp_scalar_opt for values read from the stored doc (see it for `missing`)
fn cmp_json(a: Option<&serde_json::Value>, b: Option<&serde_json::Value>, missing_last: bool, ascending: bool) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (a, b) {
        (None, None) => Equal,
        (None, _) => if missing_last { Greater } else { Less },
        (_, None) => if missing_last { Less } else { Greater },
        (Some(x), Some(y)) => if ascending { cmp_jv(x, y) } else { cmp_jv(y, x) },
    }
}
fn cmp_jv(a: &serde_json::Value, b: &serde_json::Value) -> std::cmp::Ordering {
    use std::cmp::Ordering::*;
    match (a, b) {
        (serde_json::Value::Number(x), serde_json::Value::Number(y)) => {
            x.as_f64().partial_cmp(&y.as_f64()).unwrap_or(Equal)
        }
        (serde_json::Value::String(x), serde_json::Value::String(y)) => x.cmp(y),
        (serde_json::Value::Bool(x), serde_json::Value::Bool(y)) => x.cmp(y),
        _ => Equal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index(engine: &arkimedb_storage::Engine, id: &str, ts: i64) {
        let op = arkimedb_storage::BulkOp {
            collection: None,
            kind: arkimedb_storage::BulkKind::Index { id: Some(id.into()), source: serde_json::json!({ "ts": ts }), force_version: None },
        };
        engine.bulk_write(Some("t"), vec![op]).unwrap();
    }

    fn newest(cols: &[Arc<Collection>]) -> String {
        let req: SearchRequest = serde_json::from_value(serde_json::json!({ "sort": [{ "ts": { "order": "desc" } }] })).unwrap();
        execute(cols, &req).unwrap().hits.hits[0]._id.clone()
    }

    #[test]
    fn fields_wildcard_flattens_arrays_of_objects() {
        let doc = serde_json::json!({
            "node": "n", "pos": [3, 1], "toString": { "call": "x" },
            "cert": [{ "serial": "01", "alt": ["b", "a"], "push": { "call": "x" } }, { "serial": "02", "alt": ["c"] }]
        });
        let mut paths = Vec::new();
        collect_leaf_paths(&doc, String::new(), &mut paths);
        paths.sort();
        paths.dedup();
        assert_eq!(paths, ["cert.alt", "cert.push.call", "cert.serial", "node", "pos", "toString.call"]);
        assert_eq!(extract_dotted(&doc, "cert.serial"), Some(serde_json::json!(["01", "02"])));
        assert_eq!(extract_dotted(&doc, "cert.alt"), Some(serde_json::json!(["b", "a", "c"])));
        assert_eq!(extract_dotted(&doc, "cert.push.call"), Some(serde_json::json!("x")));
        assert_eq!(extract_dotted(&doc, "pos"), Some(serde_json::json!([3, 1])));
    }

    #[test]
    fn a_sort_scan_that_raced_a_write_is_not_cached() {
        let dir = std::env::temp_dir().join(format!("arkimedb-sort-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = arkimedb_core::config::Config { data_dir: dir.clone(), ..Default::default() };
        let engine = arkimedb_storage::Engine::open(config).unwrap();
        index(&engine, "a", 1);
        engine.refresh(Some("t")).unwrap();
        let cols = engine.resolve("t").unwrap();
        let col = &cols[0];
        assert_eq!(newest(&cols), "a");

        // A search scans the sort values, a write lands, then the search caches
        // what it scanned. First with the write deferred to a refresh, then applied
        // by the bulk itself
        for (id, ts, deferred) in [("b", 2, true), ("c", 3, false)] {
            if !deferred { col.refresh_interval_ms.store(0, std::sync::atomic::Ordering::Relaxed); }
            let gen = col.sort_gen();
            let (stale, lo, hi) = scan_sort_values(col, "ts");
            index(&engine, id, ts);
            if deferred { engine.refresh(Some("t")).unwrap(); }
            col.cache_sort("ts", gen, stale, Some((lo, hi)));
            assert_eq!(newest(&cols), id);
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    // A live hunt went missing from the count of a user's hunts while it changed from queued to running
    #[test]
    fn a_doc_being_updated_is_never_missing() {
        let dir = std::env::temp_dir().join(format!("arkimedb-update-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = arkimedb_core::config::Config { data_dir: dir.clone(), ..Default::default() };
        let engine = arkimedb_storage::Engine::open(config).unwrap();
        let write = |status: &str| {
            let ops = (0..5).map(|id| arkimedb_storage::BulkOp {
                collection: None,
                kind: arkimedb_storage::BulkKind::Index { id: Some(id.to_string()), source: serde_json::json!({ "live": true, "status": status }), force_version: None },
            }).collect();
            engine.bulk_write(Some("t"), ops).unwrap();
            engine.refresh(Some("t")).unwrap();
        };
        write("queued");
        let cols = engine.resolve("t").unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        let req: SearchRequest = serde_json::from_value(serde_json::json!({ "query": { "bool": { "filter": [
            { "term": { "live": true } }, { "terms": { "status": ["queued", "paused", "running", "waiting"] } }] } } })).unwrap();
        std::thread::scope(|s| {
            let searches: Vec<_> = (0..3).map(|_| s.spawn(|| {
                let mut short = 0;
                while !done.load(std::sync::atomic::Ordering::Relaxed) {
                    if execute(&cols, &req).unwrap().hits.total.value != 5 { short += 1; }
                }
                short
            })).collect();
            for _ in 0..100 { for status in ["running", "waiting", "queued"] { write(status); } }
            done.store(true, std::sync::atomic::Ordering::Relaxed);
            assert_eq!(searches.into_iter().map(|t| t.join().unwrap()).sum::<u32>(), 0);
        });
        let _ = std::fs::remove_dir_all(&dir);
    }

    // The viewer's query log shows them
    #[test]
    fn a_search_says_how_many_shards_it_used() {
        let dir = std::env::temp_dir().join(format!("arkimedb-shards-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = arkimedb_core::config::Config { data_dir: dir.clone(), ..Default::default() };
        let engine = arkimedb_storage::Engine::open(config).unwrap();
        index(&engine, "a", 1);
        engine.refresh(Some("t")).unwrap();
        let cols = engine.resolve("t").unwrap();
        for body in [serde_json::json!({}), serde_json::json!({ "sort": [{ "ts": "desc" }] }), serde_json::json!({ "size": 0 })] {
            for (cols, n) in [(&cols[..], 1), (&[][..], 0)] {
                let req: SearchRequest = serde_json::from_value(body.clone()).unwrap();
                let resp = serde_json::to_value(execute(cols, &req).unwrap()).unwrap();
                assert_eq!(resp["_shards"], serde_json::json!({ "total": n, "successful": n, "skipped": 0, "failed": 0 }));
                assert_eq!(resp["timed_out"], false);
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    // Arkime's history view object is mapped dynamically: ES makes it text with a
    // .keyword copy and Arkime matches, sorts and groups on the copy
    #[test]
    fn keyword_copy_case_insensitive_and_escapes() {
        let dir = std::env::temp_dir().join(format!("arkimedb-kw-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = arkimedb_core::config::Config { data_dir: dir.clone(), ..Default::default() };
        let engine = arkimedb_storage::Engine::open(config).unwrap();
        let docs = [("a", "My View"), ("b", "my test"), ("c", "test"), ("d", "a*b\\c")];
        let ops = docs.iter().map(|(id, name)| arkimedb_storage::BulkOp {
            collection: None,
            kind: arkimedb_storage::BulkKind::Index { id: Some((*id).into()), source: serde_json::json!({ "view": { "name": name } }), force_version: None },
        }).collect();
        engine.bulk_write(Some("t"), ops).unwrap();
        engine.refresh(Some("t")).unwrap();
        let cols = engine.resolve("t").unwrap();
        let ids = |body: J| -> String {
            let req: SearchRequest = serde_json::from_value(body).unwrap();
            let mut ids: Vec<String> = execute(&cols, &req).unwrap().hits.hits.iter().map(|h| h._id.clone()).collect();
            ids.sort();
            ids.concat()
        };
        let q = |query: J| ids(serde_json::json!({ "query": query }));

        assert_eq!(q(serde_json::json!({ "term": { "view.name.keyword": "My View" } })), "a");
        assert_eq!(q(serde_json::json!({ "terms": { "view.name.keyword": ["test", "my test"] } })), "bc");
        assert_eq!(q(serde_json::json!({ "exists": { "field": "view.name.keyword" } })), "abcd");
        assert_eq!(q(serde_json::json!({ "exists": { "field": "nope.keyword" } })), "");
        assert_eq!(q(serde_json::json!({ "wildcard": { "view.name.keyword": { "value": "*VIEW*" } } })), "");
        assert_eq!(q(serde_json::json!({ "wildcard": { "view.name.keyword": { "value": "*VIEW*", "case_insensitive": true } } })), "a");
        assert_eq!(q(serde_json::json!({ "wildcard": { "view.name": { "value": "MY *", "case_insensitive": true } } })), "ab");
        assert_eq!(q(serde_json::json!({ "regexp": { "view.name": { "value": "MY.*", "case_insensitive": true } } })), "ab");
        assert_eq!(q(serde_json::json!({ "regexp": { "view.name": { "value": "MY.*" } } })), "");
        assert_eq!(q(serde_json::json!({ "prefix": { "view.name": { "value": "MY", "case_insensitive": true } } })), "ab");
        // a \ makes the next character literal, so \* is only a *
        assert_eq!(q(serde_json::json!({ "wildcard": { "view.name": { "value": "*\\**" } } })), "d");
        assert_eq!(q(serde_json::json!({ "wildcard": { "view.name": { "value": "a\\*b\\\\c" } } })), "d");
        assert_eq!(q(serde_json::json!({ "prefix": { "view.name": "a*" } })), "d");

        let req: SearchRequest = serde_json::from_value(serde_json::json!({
            "query": { "terms": { "view.name.keyword": ["My View", "my test", "test"] } },
            "sort": { "view.name.keyword": { "order": "desc" } },
            "aggs": { "names": { "terms": { "field": "view.name.keyword" } } }
        })).unwrap();
        let res = execute(&cols, &req).unwrap();
        assert_eq!(res.hits.hits.iter().map(|h| h._id.clone()).collect::<Vec<_>>().concat(), "cba");
        let mut keys: Vec<String> = res.aggregations.unwrap()["names"]["buckets"].as_array().unwrap().iter()
            .map(|b| b["key"].as_str().unwrap().to_string()).collect();
        keys.sort();
        assert_eq!(keys, ["My View", "my test", "test"]);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
