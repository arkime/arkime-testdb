//! Aggregations: count, sum/min/max/avg, cardinality, percentiles, terms, histogram,
//! date_histogram (incl. two-field span bucketing), filter, plus nested
//! sub-aggs.

use std::sync::Arc;
use ahash::{AHashMap, AHashSet};
use serde_json::Value as J;

use arkimedb_core::{Error, Result, Scalar, FieldType};
use arkimedb_storage::Collection;

use crate::predicate::{compile_es_query, cmp_scalar};
use crate::search::build_sort_cache;

#[derive(Debug, Clone)]
pub enum AggKind {
    Count,
    ValueCount { field: String },
    Cardinality { field: String },
    Sum   { field: String },
    Min   { field: String },
    Max   { field: String },
    Avg   { field: String },
    // count, min, max, avg and sum in one
    Stats { field: String },
    // exact, interpolated between the two nearest values like ES's t-digest
    // does on small sets; percents are 0-100
    Percentiles { field: String, percents: Vec<f64> },
    // Arkime's "has a value" max script: 1 when a row has the field, else 0,
    // ordered on first so buckets with no values for a metric rank last
    HasValue { field: String },
    // order: (key, ascending) pairs compared in turn, where a key is "_count",
    // "_key", or a metric sub-agg name (split_order_key); empty = ES default (_count desc).
    // include/exclude: ES's array form, the exact terms to keep or drop
    Terms { field: String, size: usize, min_doc_count: u64, order: Vec<(String, bool)>,
            include: Option<AHashSet<String>>, exclude: Option<AHashSet<String>> },
    // Arkime's ip:port and source/destination ip scripts, ordered as for Terms
    TermsIpPort { ip_field: String, port_field: String, size: usize, sep: String, order: Vec<(String, bool)> },
    TermsAllIp { size: usize, order: Vec<(String, bool)> },
    // order as for Terms (empty = ES default, _key asc); min_doc_count below
    // 1 is treated as 1, empty buckets are never emitted
    // offset: the buckets start that far past the interval's multiples (ES histogram offset)
    Histogram     { field: String, interval: f64, offset: f64, min_doc_count: u64, order: Vec<(String, bool)> },
    DateHistogram { field: String, interval_ms: i64, span_end_field: Option<String> },
    // one bucket: the rows that also match an ES query clause
    Filter { query: J },
}

#[derive(Debug, Clone)]
pub struct AggRequest {
    pub name: String,
    pub kind: AggKind,
    pub subs: Vec<AggRequest>,
}

#[derive(Debug, Clone)]
pub enum AggResult {
    Metric(Option<f64>),
    Long(u64),
    Cardinality(u64),
    // (percent, value) in the requested order; None when the field has no values
    Percentiles(Vec<(f64, Option<f64>)>),
    Stats(Stats),
    Buckets(Vec<Bucket>),
    TermsBuckets { buckets: Vec<Bucket>, sum_other_doc_count: u64 },
    SingleBucket { doc_count: u64, subs: AHashMap<String, AggResult> },
    Multi(AHashMap<String, AggResult>),
}

#[derive(Debug, Clone, Copy)]
pub struct Stats { pub count: u64, pub sum: f64, min: f64, max: f64 }

impl Default for Stats {
    fn default() -> Self { Stats { count: 0, sum: 0.0, min: f64::INFINITY, max: f64::NEG_INFINITY } }
}

impl Stats {
    fn add(&mut self, v: f64, count: u64) {
        self.sum += v * count as f64;
        self.count += count;
        if v < self.min { self.min = v; }
        if v > self.max { self.max = v; }
    }
    // None, ES's null, with no values
    fn min(&self) -> Option<f64> { (self.count > 0).then_some(self.min) }
    fn max(&self) -> Option<f64> { (self.count > 0).then_some(self.max) }
    fn avg(&self) -> Option<f64> { (self.count > 0).then(|| self.sum / self.count as f64) }
}

#[derive(Debug, Clone)]
pub struct Bucket {
    pub key: J,
    pub key_as_string: Option<String>,
    pub doc_count: u64,
    pub subs: AHashMap<String, AggResult>,
}

impl AggResult {
    pub fn into_json_map(self) -> serde_json::Map<String, J> {
        match self {
            AggResult::Multi(m) => {
                let mut out = serde_json::Map::new();
                for (k, v) in m { out.insert(k, v.into_json()); }
                out
            }
            other => {
                let mut out = serde_json::Map::new();
                out.insert("_".into(), other.into_json());
                out
            }
        }
    }
    fn into_json(self) -> J {
        match self {
            AggResult::Metric(v) => serde_json::json!({ "value": v }),
            AggResult::Long(v)   => serde_json::json!({ "value": v }),
            AggResult::Cardinality(v) => serde_json::json!({ "value": v }),
            AggResult::Percentiles(ps) => {
                // ES keys each percent by its double ("95.0")
                let mut values = serde_json::Map::new();
                for (p, v) in ps { values.insert(percent_key(p), serde_json::json!(v)); }
                serde_json::json!({ "values": values })
            }
            AggResult::Stats(s) => serde_json::json!({ "count": s.count, "min": s.min(), "max": s.max(), "avg": s.avg(), "sum": s.sum }),
            AggResult::Multi(m) => {
                let mut out = serde_json::Map::new();
                for (k, v) in m { out.insert(k, v.into_json()); }
                J::Object(out)
            }
            AggResult::Buckets(b) => {
                let buckets: Vec<J> = b.into_iter().map(|bk| {
                    let mut o = serde_json::Map::new();
                    o.insert("key".into(), bk.key);
                    if let Some(s) = bk.key_as_string { o.insert("key_as_string".into(), J::String(s)); }
                    o.insert("doc_count".into(), J::Number(bk.doc_count.into()));
                    for (k, v) in bk.subs { o.insert(k, v.into_json()); }
                    J::Object(o)
                }).collect();
                serde_json::json!({ "buckets": buckets })
            }
            AggResult::TermsBuckets { buckets: b, sum_other_doc_count } => {
                let buckets: Vec<J> = b.into_iter().map(|bk| {
                    let mut o = serde_json::Map::new();
                    o.insert("key".into(), bk.key);
                    if let Some(s) = bk.key_as_string { o.insert("key_as_string".into(), J::String(s)); }
                    o.insert("doc_count".into(), J::Number(bk.doc_count.into()));
                    for (k, v) in bk.subs { o.insert(k, v.into_json()); }
                    J::Object(o)
                }).collect();
                serde_json::json!({
                    "doc_count_error_upper_bound": 0,
                    "sum_other_doc_count": sum_other_doc_count,
                    "buckets": buckets,
                })
            }
            AggResult::SingleBucket { doc_count, subs } => {
                // ES puts a single bucket agg's sub-aggs beside its doc_count
                let mut o = serde_json::Map::new();
                o.insert("doc_count".into(), J::Number(doc_count.into()));
                for (k, v) in subs { o.insert(k, v.into_json()); }
                J::Object(o)
            }
        }
    }
}

pub fn compile_aggs(j: &J) -> Result<Vec<AggRequest>> {
    let Some(obj) = j.as_object() else { return Err(Error::BadRequest("aggs must be object".into())); };
    let mut out = Vec::with_capacity(obj.len());
    for (name, spec) in obj { out.push(compile_one(name, spec)?); }
    Ok(out)
}
fn compile_one(name: &str, spec: &J) -> Result<AggRequest> {
    let o = spec.as_object().ok_or_else(|| Error::BadRequest("agg must be object".into()))?;
    let mut subs = Vec::new();
    if let Some(sub_j) = o.get("aggs").or(o.get("aggregations")) {
        if let Some(sub_obj) = sub_j.as_object() {
            for (k, v) in sub_obj { subs.push(compile_one(k, v)?); }
        }
    }
    let mut kind: Option<AggKind> = None;
    for (k, v) in o {
        if matches!(k.as_str(), "aggs" | "aggregations" | "meta") { continue; }
        kind = Some(match k.as_str() {
            "value_count" => AggKind::ValueCount { field: field_of(v)? },
            "cardinality" => AggKind::Cardinality { field: field_of(v)? },
            "sum" => AggKind::Sum { field: field_of(v)? },
            "min" => AggKind::Min { field: field_of(v)? },
            "max" if v.get("script").is_some() => match has_value_field(v) {
                Some(f) => AggKind::HasValue { field: f },
                None => return Err(Error::BadRequest("unsupported max script".into())),
            },
            "max" => AggKind::Max { field: field_of(v)? },
            "avg" => AggKind::Avg { field: field_of(v)? },
            "stats" => AggKind::Stats { field: field_of(v)? },
            "percentiles" => {
                // ES's default percents when none are given
                let percents = match v.get("percents") {
                    Some(J::Array(a)) => a.iter().map(|x| x.as_f64().ok_or_else(|| Error::BadRequest("percents must be numbers".into()))).collect::<Result<Vec<f64>>>()?,
                    Some(_) => return Err(Error::BadRequest("percents must be an array".into())),
                    None => vec![1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0],
                };
                if percents.iter().any(|p| !(0.0..=100.0).contains(p)) {
                    return Err(Error::BadRequest("percent must be in [0, 100]".into()));
                }
                AggKind::Percentiles { field: field_of(v)?, percents }
            }
            "terms" => {
                if let Some(script) = v.get("script") {
                    let src = script.get("source").or_else(|| script.get("inline")).and_then(|x| x.as_str()).unwrap_or("");
                    let size = v.get("size").and_then(|x| x.as_u64()).unwrap_or(10) as usize;
                    // Dual-IP: summary "allIp" script returns [source.ip, destination.ip]
                    if src.contains("source.ip") && src.contains("destination.ip")
                        && !src.contains("port") {
                        kind = Some(AggKind::TermsAllIp { size, order: parse_order(v) });
                        continue;
                    }
                    // IP + port composite. Detect separator: '_' vs ':' (default ':'; IPv6 falls back to '.').
                    let sep = if src.contains("'_'") || src.contains("\"_\"") { "_".to_string() } else { ":".to_string() };
                    if src.contains("destination.ip") && src.contains("destination.port") {
                        kind = Some(AggKind::TermsIpPort { ip_field: "destination.ip".into(), port_field: "destination.port".into(), size, sep, order: parse_order(v) });
                        continue;
                    }
                    if src.contains("source.ip") && src.contains("source.port") {
                        kind = Some(AggKind::TermsIpPort { ip_field: "source.ip".into(), port_field: "source.port".into(), size, sep, order: parse_order(v) });
                        continue;
                    }
                }
                let f = field_of(v)?;
                let size = v.get("size").and_then(|x| x.as_u64()).unwrap_or(10) as usize;
                let mdc  = v.get("min_doc_count").and_then(|x| x.as_u64()).unwrap_or(1);
                AggKind::Terms { field: f, size, min_doc_count: mdc, order: parse_order(v),
                                 include: parse_term_set(v, "include")?, exclude: parse_term_set(v, "exclude")? }
            }
            "histogram" => {
                let f = field_of(v)?;
                let interval = v.get("interval").and_then(|x| x.as_f64()).unwrap_or(1.0);
                let offset = v.get("offset").and_then(|x| x.as_f64()).unwrap_or(0.0);
                let mdc = v.get("min_doc_count").and_then(|x| x.as_u64()).unwrap_or(0).max(1);
                AggKind::Histogram { field: f, interval, offset, min_doc_count: mdc, order: parse_order(v) }
            }
            "date_histogram" => {
                let f = field_of(v)?;
                let interval = v.get("fixed_interval").or(v.get("interval"))
                    .and_then(|x| x.as_str()).unwrap_or("1d");
                let ms = parse_interval_ms(interval)?;
                let end_field = v.get("span_end_field").and_then(|x| x.as_str()).map(String::from);
                AggKind::DateHistogram { field: f, interval_ms: ms, span_end_field: end_field }
            }
            "filter" => AggKind::Filter { query: v.clone() },
            _ => continue,
        });
    }
    let kind = kind.unwrap_or(AggKind::Count);
    Ok(AggRequest { name: name.to_string(), kind, subs })
}
/// The field of Arkime's "has a value" script on a max agg, None for any other script.
fn has_value_field(v: &J) -> Option<String> {
    let script = v.get("script")?;
    let src = script.get("source").or_else(|| script.get("inline")).and_then(|x| x.as_str())?;
    let compact: String = src.chars().filter(|c| !c.is_whitespace()).collect();
    if compact != "doc.containsKey(params.f)&&doc[params.f].size()>0?1:0" { return None; }
    script.get("params")?.get("f")?.as_str().map(String::from)
}
/// A terms agg's include or exclude in ES's array form (exact terms, compared
/// as the bucket key's string); the regex and partition forms are refused
/// rather than ignored, which would count terms the client left out.
fn parse_term_set(v: &J, name: &str) -> Result<Option<AHashSet<String>>> {
    match v.get(name) {
        None | Some(J::Null) => Ok(None),
        Some(J::Array(a)) => Ok(Some(a.iter().map(term_string).collect())),
        Some(_) => Err(Error::BadRequest(format!("terms {name} is only supported as an array of terms"))),
    }
}
/// A term as a string to compare with include/exclude: a JSON string's own text, else the JSON.
fn term_string(v: &J) -> String {
    match v { J::String(s) => s.clone(), other => other.to_string() }
}
/// A bucket agg's `order`: (key, ascending) pairs where a key is "_count",
/// "_key" or a sub-agg name, from one object or ES's array of them; empty when absent.
fn parse_order(v: &J) -> Vec<(String, bool)> {
    let first = |m: &serde_json::Map<String, J>| m.iter().next().map(|(k, dir)| {
        (k.clone(), dir.as_str().map(|s| s.eq_ignore_ascii_case("asc")).unwrap_or(false))
    });
    match v.get("order") {
        Some(J::Object(m)) => first(m).into_iter().collect(),
        Some(J::Array(a)) => a.iter().filter_map(|x| x.as_object()).filter_map(first).collect(),
        _ => Vec::new(),
    }
}
/// One `order` key's values for each candidate bucket.
enum OrderCol { Count, Key, Metric(Vec<f64>) }
/// Candidate indexes sorted by each order key in turn, then by the bucket key ascending.
fn order_index(n: usize, cols: &[(OrderCol, bool)], count: impl Fn(usize) -> u64,
               key_cmp: impl Fn(usize, usize) -> std::cmp::Ordering) -> Vec<usize> {
    let mut idx: Vec<usize> = (0..n).collect();
    idx.sort_by(|&a, &b| {
        for (col, asc) in cols {
            let ord = match col {
                OrderCol::Count => count(a).cmp(&count(b)),
                OrderCol::Key => key_cmp(a, b),
                OrderCol::Metric(v) => v[a].total_cmp(&v[b]),
            };
            let ord = if *asc { ord } else { ord.reverse() };
            if ord != std::cmp::Ordering::Equal { return ord; }
        }
        key_cmp(a, b)
    });
    idx
}
/// ES's key for a percent in a percentiles result: Java's Double.toString
/// for the usual ones, 95 -> "95.0", 99.9 -> "99.9".
fn percent_key(p: f64) -> String {
    if p.fract() == 0.0 { format!("{p:.1}") } else { format!("{p}") }
}
/// An order key naming a sub-agg: "name", or "name[95.0]" or "name.sum" for
/// one value of a multi-value metric (a percentile, one of stats). Returns
/// (name, that value's key). A name can have dots of its own, so `is_sub`
/// says whether the whole key is one.
fn split_order_key(key: &str, is_sub: impl Fn(&str) -> bool) -> (&str, Option<&str>) {
    if let (Some(i), true) = (key.find('['), key.ends_with(']')) {
        return (&key[..i], Some(&key[i + 1..key.len() - 1]));
    }
    match key.rsplit_once('.') {
        Some((name, value)) if !is_sub(key) => (name, Some(value)),
        _ => (key, None),
    }
}
/// A metric result's value to order buckets by; a percentiles result gives
/// the percent the order key names (its first when it names none), a stats
/// result the value it names. None when the result isn't a metric.
fn metric_order_value(res: &AggResult, which: Option<&str>) -> Option<f64> {
    match res {
        AggResult::Metric(v) => Some(v.unwrap_or(f64::NEG_INFINITY)),
        AggResult::Long(n) | AggResult::Cardinality(n) => Some(*n as f64),
        AggResult::Percentiles(ps) => {
            let want = which.and_then(|w| w.parse::<f64>().ok());
            let hit = match want { Some(w) => ps.iter().find(|(p, _)| *p == w), None => ps.first() };
            hit.map(|(_, v)| v.unwrap_or(f64::NEG_INFINITY))
        }
        AggResult::Stats(s) => match which? {
            "count" => Some(s.count as f64),
            "sum" => Some(s.sum),
            "min" => Some(s.min().unwrap_or(f64::NEG_INFINITY)),
            "max" => Some(s.max().unwrap_or(f64::NEG_INFINITY)),
            "avg" => Some(s.avg().unwrap_or(f64::NEG_INFINITY)),
            _ => None,
        },
        _ => None,
    }
}
/// Sorts finished histogram buckets (every sub-agg already computed) by
/// `order`: _key, _count or a metric sub-agg's value for each key in turn,
/// with the key as the tiebreak; buckets under min_doc_count are dropped first.
fn order_histogram_buckets(mut buckets: Vec<Bucket>, min_doc_count: u64, order: &[(String, bool)]) -> Result<Vec<Bucket>> {
    buckets.retain(|b| b.doc_count >= min_doc_count);
    let key_of = |b: &Bucket| b.key.as_f64().unwrap_or(0.0);
    let mut cols = Vec::with_capacity(order.len());
    for (order_key, asc) in order {
        let col = match order_key.as_str() {
            "_count" => OrderCol::Count,
            "_key" => OrderCol::Key,
            _ => {
                let (sub_name, which) = split_order_key(order_key, |name| buckets.iter().any(|b| b.subs.contains_key(name)));
                let mut vals = Vec::with_capacity(buckets.len());
                for b in &buckets {
                    vals.push(match b.subs.get(sub_name) {
                        Some(res) => metric_order_value(res, which)
                            .ok_or_else(|| Error::BadRequest(format!("histogram order agg is not a metric: {sub_name}")))?,
                        None => return Err(Error::BadRequest(format!("histogram order references unknown agg: {sub_name}"))),
                    });
                }
                OrderCol::Metric(vals)
            }
        };
        cols.push((col, *asc));
    }
    let idx = order_index(buckets.len(), &cols, |i| buckets[i].doc_count,
                          |a, b| key_of(&buckets[a]).total_cmp(&key_of(&buckets[b])));
    let mut taken: Vec<Option<Bucket>> = buckets.into_iter().map(Some).collect();
    Ok(idx.into_iter().map(|i| taken[i].take().unwrap()).collect())
}
fn field_of(v: &J) -> Result<String> {
    v.get("field").and_then(|x| x.as_str()).map(String::from)
        .ok_or_else(|| Error::BadRequest("agg.field required".into()))
}
fn parse_interval_ms(s: &str) -> Result<i64> {
    // accept Nms/Ns/Nm/Nh/Nd/Nw
    let s = s.trim();
    let (num_s, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: i64 = num_s.parse().map_err(|_| Error::BadRequest("bad interval".into()))?;
    let mul = match unit {
        "ms" => 1, "s" => 1_000, "m" => 60_000, "h" => 3_600_000,
        "d" => 86_400_000, "w" => 604_800_000, "" => 86_400_000,
        _ => return Err(Error::BadRequest(format!("unsupported interval unit: {unit}"))),
    };
    Ok(n * mul)
}

// ES refuses terms aggs on text fields (no fielddata); match it so clients see the same error.
fn reject_text_terms(cols: &[Arc<Collection>], specs: &[AggRequest]) -> Result<()> {
    for spec in specs {
        if let AggKind::Terms { field, .. } = &spec.kind {
            if cols.iter().any(|c| c.schema.read().fields.get(field) == Some(&FieldType::Text)) {
                return Err(Error::BadRequest(format!(
                    "Text fields are not optimised for operations that require per-document field data like aggregations and sorting, so these operations are disabled by default. Please use a keyword field instead. Alternatively, set fielddata=true on [{field}] in order to load field data by uninverting the inverted index. Note that this can use significant memory."
                )));
            }
        }
        reject_text_terms(cols, &spec.subs)?;
    }
    Ok(())
}

pub fn run_aggs(cols: &[Arc<Collection>], query_json: &J, specs: &[AggRequest]) -> Result<AggResult> {
    reject_text_terms(cols, specs)?;
    // Compute the matching row bitmap per collection, once.
    let mut sets: Vec<(Arc<Collection>, roaring::RoaringBitmap)> = Vec::with_capacity(cols.len());
    for col in cols {
        let q = compile_es_query(query_json, col)?;
        // No reindex_lock on reads — search tolerates slightly stale data.
        let bm = q.eval(col)?;
        sets.push((col.clone(), bm));
    }
    let mut out = AHashMap::new();
    for spec in specs {
        out.insert(spec.name.clone(), run_one(&sets, spec)?);
    }
    Ok(AggResult::Multi(out))
}

type PerCol = Vec<(Arc<Collection>, roaring::RoaringBitmap)>;
/// A terms bucket before ranking: its key, doc count, rows per collection,
/// and the encoded key that breaks ties (ES's key ascending).
type TermsCandidate = (Scalar, u64, PerCol, Vec<u8>);

/// Adds one collection's rows for a term to the candidates, keyed by `k`.
fn add_candidate(merged: &mut Vec<TermsCandidate>, keyed: &mut AHashMap<Vec<u8>, usize>, k: Vec<u8>,
                 s: &Scalar, col: &Arc<Collection>, hits: roaring::RoaringBitmap) {
    let n = hits.len();
    match keyed.get(&k).copied() {
        Some(i) => {
            merged[i].1 += n;
            merged[i].2.push((col.clone(), hits));
        }
        None => {
            keyed.insert(k.clone(), merged.len());
            merged.push((s.clone(), n, vec![(col.clone(), hits)], k));
        }
    }
}

/// A candidate's rows as one bitmap per collection, the row sets its sub-aggs run over.
fn subs_sets_of(sets: &[(Arc<Collection>, roaring::RoaringBitmap)], per_col: &PerCol) -> PerCol {
    sets.iter().map(|(c, _)| {
        let mut acc = roaring::RoaringBitmap::new();
        for (cc, bb) in per_col { if Arc::ptr_eq(cc, c) { acc |= bb; } }
        (c.clone(), acc)
    }).collect()
}

/// Ranks terms candidates BEFORE truncating to size, then makes the first
/// `size` of them buckets with their sub-aggs. ES's default is count desc;
/// each `order` key may name _count, _key, or a metric sub-agg (computed for
/// every candidate), and the encoded key ascending breaks ties.
fn terms_result(sets: &[(Arc<Collection>, roaring::RoaringBitmap)], spec: &AggRequest, mut merged: Vec<TermsCandidate>,
                size: usize, min_doc_count: u64, order: &[(String, bool)]) -> Result<AggResult> {
    if order.is_empty() {
        merged.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.3.cmp(&b.3)));
    } else {
        let mut cols = Vec::with_capacity(order.len());
        for (order_key, asc) in order {
            let col = match order_key.as_str() {
                "_count" => OrderCol::Count,
                "_key" => OrderCol::Key,
                _ => {
                    let (sub_name, which) = split_order_key(order_key, |name| spec.subs.iter().any(|s| s.name == name));
                    let Some(sub) = spec.subs.iter().find(|s| s.name == sub_name) else {
                        return Err(Error::BadRequest(format!("terms order references unknown agg: {sub_name}")));
                    };
                    let mut vals: Vec<f64> = Vec::with_capacity(merged.len());
                    for (_, _, per_col, _) in &merged {
                        let Some(v) = metric_order_value(&run_one(&subs_sets_of(sets, per_col), sub)?, which) else {
                            return Err(Error::BadRequest(format!("terms order agg is not a metric: {sub_name}")));
                        };
                        vals.push(v);
                    }
                    OrderCol::Metric(vals)
                }
            };
            cols.push((col, *asc));
        }
        let idx = order_index(merged.len(), &cols, |i| merged[i].1, |a, b| merged[a].3.cmp(&merged[b].3));
        let mut taken: Vec<Option<_>> = merged.into_iter().map(Some).collect();
        merged = idx.into_iter().map(|i| taken[i].take().unwrap()).collect();
    }
    let total: u64 = merged.iter().map(|m| m.1).sum();
    let mut kept: u64 = 0;
    let mut buckets = Vec::new();
    for (s, n, per_col, _) in merged.into_iter().take(size) {
        if n < min_doc_count { continue; }
        let subs_sets = subs_sets_of(sets, &per_col);
        let mut sub_out = AHashMap::new();
        for sub in &spec.subs { sub_out.insert(sub.name.clone(), run_one(&subs_sets, sub)?); }
        kept += n;
        buckets.push(Bucket { key: scalar_to_json(&s), key_as_string: None, doc_count: n, subs: sub_out });
    }
    Ok(AggResult::TermsBuckets { buckets, sum_other_doc_count: total.saturating_sub(kept) })
}

fn run_one(sets: &[(Arc<Collection>, roaring::RoaringBitmap)], spec: &AggRequest) -> Result<AggResult> {
    match &spec.kind {
        AggKind::Count => {
            let total: u64 = sets.iter().map(|(_, b)| b.len()).sum();
            Ok(AggResult::Long(total))
        }
        AggKind::ValueCount { field } => {
            let mut n = 0u64;
            for (col, bm) in sets {
                col.index.for_each_value_count(field, bm, |_s, count| { n += count; });
            }
            Ok(AggResult::Long(n))
        }
        AggKind::Cardinality { field } => {
            // exact (not HLL) — scales to a few million distinct values comfortably
            let mut seen: AHashSet<Vec<u8>> = AHashSet::new();
            for (col, bm) in sets {
                col.index.for_each_value(field, |s, vb| {
                    if !(vb & bm).is_empty() {
                        seen.insert(arkimedb_storage::codec::encode_key(field, s));
                    }
                });
            }
            Ok(AggResult::Cardinality(seen.len() as u64))
        }
        AggKind::Sum { field } | AggKind::Min { field } | AggKind::Max { field } | AggKind::Avg { field } | AggKind::Stats { field } => {
            let mut stats = Stats::default();
            for (col, bm) in sets {
                // a value a row repeats counts each time, like ES
                col.index.for_each_value_count(field, bm, |s, count| {
                    if let Some(v) = scalar_to_f64(s) { stats.add(v, count); }
                });
            }
            Ok(match spec.kind {
                AggKind::Sum{..} => AggResult::Metric(Some(stats.sum)),
                AggKind::Min{..} => AggResult::Metric(stats.min()),
                AggKind::Max{..} => AggResult::Metric(stats.max()),
                AggKind::Avg{..} => AggResult::Metric(stats.avg()),
                _ => AggResult::Stats(stats),
            })
        }
        AggKind::HasValue { field } => {
            // ES's max of the script's 1 or 0 per row, null with no rows
            if sets.iter().all(|(_, bm)| bm.is_empty()) { return Ok(AggResult::Metric(None)); }
            let mut has = false;
            for (col, bm) in sets {
                col.index.for_each_value(field, |_s, vb| {
                    if !has && !vb.is_disjoint(bm) { has = true; }
                });
                if has { break; }
            }
            Ok(AggResult::Metric(Some(if has { 1.0 } else { 0.0 })))
        }
        AggKind::Percentiles { field, percents } => {
            // the index hands each distinct value with its rows, so the
            // values' counts are enough: memory goes with distinct values,
            // not rows (a row with several values counts each, repeats too, like ES)
            let mut counts: Vec<(f64, u64)> = Vec::new();
            for (col, bm) in sets {
                col.index.for_each_value_count(field, bm, |s, count| {
                    if let Some(v) = scalar_to_f64(s) { counts.push((v, count)); }
                });
            }
            Ok(AggResult::Percentiles(percents.iter().map(|p| (*p, weighted_percentile(&mut counts, *p))).collect()))
        }
        AggKind::Terms { field, size, min_doc_count, order, include, exclude } => {
            // Merge term counts across all collections. Keep per-collection
            // bitmaps separate so sub-aggs see the right row set and so that
            // row-ID collisions across collections don't collapse counts.
            let mut merged: Vec<TermsCandidate> = Vec::new();
            let mut keyed: AHashMap<Vec<u8>, usize> = AHashMap::new();
            for (col, bm) in sets {
                col.index.for_each_value(field, |s, vb| {
                    let hits = vb & bm;
                    if hits.is_empty() { return; }
                    if include.is_some() || exclude.is_some() {
                        let t = term_string(&scalar_to_json(s));
                        if include.as_ref().is_some_and(|i| !i.contains(&t)) { return; }
                        if exclude.as_ref().is_some_and(|e| e.contains(&t)) { return; }
                    }
                    add_candidate(&mut merged, &mut keyed, arkimedb_storage::codec::encode_key(field, s), s, col, hits);
                });
            }
            terms_result(sets, spec, merged, *size, *min_doc_count, order)
        }
        AggKind::TermsIpPort { ip_field, port_field, size, sep: sep_arg, order } => {
            let mut merged: Vec<TermsCandidate> = Vec::new();
            let mut keyed: AHashMap<Vec<u8>, usize> = AHashMap::new();
            for (col, bm) in sets {
                // Build per-port row bitmap map
                let mut port_map: Vec<(Scalar, roaring::RoaringBitmap)> = Vec::new();
                col.index.for_each_value(port_field, |s, vb| {
                    let h = vb & bm;
                    if !h.is_empty() { port_map.push((s.clone(), h)); }
                });
                col.index.for_each_value(ip_field, |ip_s, ip_vb| {
                    let ip_hits = ip_vb & bm;
                    if ip_hits.is_empty() { return; }
                    let ip_str = match ip_s {
                        Scalar::Ip(a) => arkimedb_core::value::ip_to_string(*a),
                        Scalar::Str(s) => s.to_string(),
                        _ => format!("{:?}", ip_s),
                    };
                    for (port_s, port_vb) in &port_map {
                        let both = &ip_hits & port_vb;
                        if both.is_empty() { continue; }
                        let port_str = match port_s {
                            Scalar::I64(n) => n.to_string(),
                            Scalar::U64(n) => n.to_string(),
                            Scalar::F64(n) => (*n as i64).to_string(),
                            Scalar::Str(s) => s.to_string(),
                            _ => format!("{:?}", port_s),
                        };
                        let sep = if sep_arg == "_" { "_" } else if ip_str.contains('.') && !ip_str.contains(':') { ":" } else { "." };
                        let key = format!("{}{}{}", ip_str, sep, port_str);
                        // a script's string keys tie-break in byte order
                        add_candidate(&mut merged, &mut keyed, key.as_bytes().to_vec(), &Scalar::Str(key), col, both);
                    }
                });
            }
            terms_result(sets, spec, merged, *size, 1, order)
        }
        AggKind::TermsAllIp { size, order } => {
            // Union of source.ip and destination.ip values — a doc contributes
            // to both its source and destination IP buckets.
            let mut merged: Vec<TermsCandidate> = Vec::new();
            let mut keyed: AHashMap<Vec<u8>, usize> = AHashMap::new();
            for (col, bm) in sets {
                for field in &["source.ip", "destination.ip"] {
                    col.index.for_each_value(field, |s, vb| {
                        let hits = vb & bm;
                        if hits.is_empty() { return; }
                        add_candidate(&mut merged, &mut keyed, arkimedb_storage::codec::encode_key("ip", s), s, col, hits);
                    });
                }
            }
            // a doc from an IP to itself has it on both sides, which ES counts once
            for c in &mut merged {
                c.1 = subs_sets_of(sets, &c.2).iter().map(|(_, b)| b.len()).sum();
            }
            terms_result(sets, spec, merged, *size, 1, order)
        }
        AggKind::Histogram { field, interval, offset, min_doc_count, order } => {
            // Fast path: if all sub-aggs are metric (sum/min/max/avg/value_count)
            // and the histogram field + sub-agg fields are indexable, avoid
            // the quadratic "for each bucket, for each metric, iterate all
            // unique values" scan. Instead build row->Scalar maps once per
            // field (cached on Collection via sort_cache) and do a single
            // pass over the matching rows.
            if let Some(AggResult::Buckets(fast)) = try_histogram_metric_fast(sets, field, *interval, *offset, &spec.subs)? {
                return Ok(AggResult::Buckets(order_histogram_buckets(fast, *min_doc_count, order)?));
            }
            let mut acc: AHashMap<i64, u64> = AHashMap::new();
            // Per-bucket row bitmaps, scoped to each collection, so sub-aggs
            // get the right restriction in multi-index queries.
            let mut bucket_sets: AHashMap<i64, Vec<(Arc<Collection>, roaring::RoaringBitmap)>> = AHashMap::new();
            for (col, bm) in sets {
                let mut local: AHashMap<i64, roaring::RoaringBitmap> = AHashMap::new();
                // Probe the main field first.
                let mut saw_any = false;
                col.index.for_each_value(field, |_s, _vb| { saw_any = true; });
                if saw_any {
                    col.index.for_each_value(field, |s, vb| {
                        let Some(v) = scalar_to_f64(s) else { return; };
                        // Bucket start value (aligned to interval, from offset).
                        let key = histogram_key(v, *interval, *offset);
                        let hits = vb & bm;
                        if hits.is_empty() { return; }
                        *acc.entry(key).or_default() += hits.len();
                        *local.entry(key).or_default() |= hits;
                    });
                } else {
                    // Range-typed field (e.g., packetRange): flattened as
                    // "<field>.gte" / "<field>.lte". A doc contributes to
                    // every bucket its [gte, lte] span overlaps.
                    let gte_f = format!("{}.gte", field);
                    let lte_f = format!("{}.lte", field);
                    let mut start_of: AHashMap<u32, i64> = AHashMap::new();
                    col.index.for_each_value(&gte_f, |s, vb| {
                        if let Some(ms) = scalar_to_i64_ms(s) {
                            for r in (vb & bm).iter() { start_of.insert(r, ms); }
                        }
                    });
                    let iv = *interval as i64;
                    let off = *offset as i64;
                    if iv > 0 {
                        col.index.for_each_value(&lte_f, |s, vb| {
                            if let Some(end_ms) = scalar_to_i64_ms(s) {
                                for r in (vb & bm).iter() {
                                    let Some(start_ms) = start_of.get(&r).copied() else { continue; };
                                    let (lo, hi) = (start_ms.min(end_ms), start_ms.max(end_ms));
                                    let first = (lo - off).div_euclid(iv) * iv + off;
                                    let mut k = first;
                                    while k <= hi {
                                        *acc.entry(k).or_default() += 1;
                                        local.entry(k).or_default().insert(r);
                                        k += iv;
                                    }
                                }
                            }
                        });
                    }
                }
                for (k, rb) in local {
                    bucket_sets.entry(k).or_default().push((col.clone(), rb));
                }
            }
            let mut keys: Vec<i64> = acc.keys().copied().collect(); keys.sort();
            let mut buckets = Vec::new();
            for k in keys {
                let count = acc[&k];
                let per_col = bucket_sets.remove(&k).unwrap_or_default();
                let subs_sets: Vec<(Arc<Collection>, roaring::RoaringBitmap)> = sets.iter().map(|(c, _)| {
                    let rb = per_col.iter().find(|(cc, _)| Arc::ptr_eq(cc, c))
                        .map(|(_, b)| b.clone())
                        .unwrap_or_default();
                    (c.clone(), rb)
                }).collect();
                let mut sub_out = AHashMap::new();
                for sub in &spec.subs { sub_out.insert(sub.name.clone(), run_one(&subs_sets, sub)?); }
                let key_val = serde_json::json!(k);
                buckets.push(Bucket {
                    key: key_val,
                    key_as_string: None,
                    doc_count: count,
                    subs: sub_out,
                });
            }
            Ok(AggResult::Buckets(order_histogram_buckets(buckets, *min_doc_count, order)?))
        }
        AggKind::DateHistogram { field, interval_ms, span_end_field } => {
            // Two-field span bucketing: if span_end_field is set, a doc with
            // [start, end] contributes to every bucket its span overlaps.
            // Also maintain per-bucket row bitmaps (per collection) so sub-aggs
            // are computed over only the rows that fall in that bucket.
            let mut acc: AHashMap<i64, u64> = AHashMap::new();
            // bucket_key -> Vec<(col, bitmap)> (one entry per collection; collections without hits are omitted)
            let mut bucket_sets: AHashMap<i64, Vec<(Arc<Collection>, roaring::RoaringBitmap)>> = AHashMap::new();
            for (col, bm) in sets {
                if let Some(end_f) = span_end_field {
                    // row -> start
                    let mut start_of: AHashMap<u32, i64> = AHashMap::new();
                    col.index.for_each_value(field, |s, vb| {
                        if let Some(ms) = scalar_to_i64_ms(s) {
                            for r in (vb & bm).iter() { start_of.insert(r, ms); }
                        }
                    });
                    // per-bucket local bitmap for this collection
                    let mut local: AHashMap<i64, roaring::RoaringBitmap> = AHashMap::new();
                    col.index.for_each_value(end_f, |s, vb| {
                        if let Some(end_ms) = scalar_to_i64_ms(s) {
                            for r in (vb & bm).iter() {
                                let Some(start_ms) = start_of.get(&r).copied() else { continue; };
                                let (lo, hi) = (start_ms.min(end_ms), start_ms.max(end_ms));
                                let first = (lo / interval_ms) * interval_ms;
                                let mut k = first;
                                while k <= hi {
                                    *acc.entry(k).or_default() += 1;
                                    local.entry(k).or_default().insert(r);
                                    k += interval_ms;
                                }
                            }
                        }
                    });
                    for (k, rb) in local {
                        bucket_sets.entry(k).or_default().push((col.clone(), rb));
                    }
                } else {
                    let mut local: AHashMap<i64, roaring::RoaringBitmap> = AHashMap::new();
                    col.index.for_each_value(field, |s, vb| {
                        if let Some(ms) = scalar_to_i64_ms(s) {
                            let key = (ms / interval_ms) * interval_ms;
                            let hits = vb & bm;
                            if hits.is_empty() { return; }
                            *acc.entry(key).or_default() += hits.len();
                            let e = local.entry(key).or_default();
                            *e |= hits;
                        }
                    });
                    for (k, rb) in local {
                        bucket_sets.entry(k).or_default().push((col.clone(), rb));
                    }
                }
            }
            let mut keys: Vec<i64> = acc.keys().copied().collect(); keys.sort();
            let mut buckets = Vec::new();
            for k in keys {
                let n = acc[&k];
                let mut sub_out = AHashMap::new();
                // Restrict sub-aggs to docs in this bucket; include every
                // collection (empty bitmap for those with no hits in bucket).
                let per_col = bucket_sets.remove(&k).unwrap_or_default();
                let subs_sets: Vec<(Arc<Collection>, roaring::RoaringBitmap)> = sets.iter().map(|(c, _)| {
                    let rb = per_col.iter().find(|(cc, _)| Arc::ptr_eq(cc, c))
                        .map(|(_, b)| b.clone())
                        .unwrap_or_default();
                    (c.clone(), rb)
                }).collect();
                for sub in &spec.subs { sub_out.insert(sub.name.clone(), run_one(&subs_sets, sub)?); }
                buckets.push(Bucket {
                    key: serde_json::json!(k),
                    key_as_string: Some(iso_ms(k)),
                    doc_count: n,
                    subs: sub_out,
                });
            }
            Ok(AggResult::Buckets(buckets))
        }
        AggKind::Filter { query } => {
            // the clause compiles per collection, like the search query does
            let mut filtered = Vec::with_capacity(sets.len());
            let mut doc_count = 0u64;
            for (col, bm) in sets {
                let hits = compile_es_query(query, col)?.eval(col)? & bm;
                doc_count += hits.len();
                filtered.push((col.clone(), hits));
            }
            let mut subs = AHashMap::new();
            for sub in &spec.subs { subs.insert(sub.name.clone(), run_one(&filtered, sub)?); }
            Ok(AggResult::SingleBucket { doc_count, subs })
        }
    }
}

/// The p-th percentile (0-100) of values given with their counts: linear
/// between the two values nearest rank p/100 * (n - 1), as numpy and R-7 do.
/// Sorts `counts` in place; None when there are no values.
fn weighted_percentile(counts: &mut [(f64, u64)], p: f64) -> Option<f64> {
    let n: u64 = counts.iter().map(|c| c.1).sum();
    if n == 0 { return None; }
    counts.sort_by(|a, b| a.0.total_cmp(&b.0));
    let rank = p / 100.0 * (n - 1) as f64;
    let lo = rank.floor() as u64;
    let hi = rank.ceil() as u64;
    // the value at a 0-based position among all n
    let at = |pos: u64| -> f64 {
        let mut seen = 0u64;
        for (v, c) in counts.iter() {
            seen += c;
            if pos < seen { return *v; }
        }
        counts[counts.len() - 1].0
    };
    let (a, b) = (at(lo), at(hi));
    Some(a + (b - a) * (rank - lo as f64))
}
fn scalar_to_f64(s: &Scalar) -> Option<f64> {
    Some(match s {
        Scalar::I64(v) => *v as f64,
        Scalar::U64(v) => *v as f64,
        Scalar::F64(v) => *v,
        Scalar::Ts(v)  => *v as f64,
        Scalar::Bool(b) => if *b { 1.0 } else { 0.0 },
        _ => return None,
    })
}
fn scalar_to_i64_ms(s: &Scalar) -> Option<i64> {
    Some(match s {
        Scalar::Ts(v) => *v,
        Scalar::I64(v) => *v,
        Scalar::U64(v) => *v as i64,
        Scalar::F64(v) => *v as i64,
        _ => return None,
    })
}
fn scalar_to_json(s: &Scalar) -> J {
    match s {
        Scalar::Null => J::Null,
        Scalar::Bool(b) => J::Bool(*b),
        Scalar::I64(v) => serde_json::json!(*v),
        Scalar::U64(v) => serde_json::json!(*v),
        Scalar::F64(v) => serde_json::json!(*v),
        Scalar::Str(v) => J::String(v.clone()),
        Scalar::Ip(v)  => J::String(arkimedb_core::value::ip_to_string(*v)),
        Scalar::Ts(v)  => serde_json::json!(*v),
        Scalar::Json(v) => v.clone(),
    }
}
fn iso_ms(ms: i64) -> String {
    // formatted as ISO-8601 UTC
    let secs = ms / 1000; let sub = (ms % 1000).unsigned_abs();
    let odt = time::OffsetDateTime::from_unix_timestamp(secs).unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
    format!("{}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        odt.year(), u8::from(odt.month()), odt.day(),
        odt.hour(), odt.minute(), odt.second(), sub)
}

// Suppress unused warnings while we stabilize.
#[allow(dead_code)]
fn _touch(_s: &Scalar) { let _ = cmp_scalar(&Scalar::Null, &Scalar::Null); let _ = FieldType::Keyword; }

/// The start of the histogram bucket a value falls in: the multiple of
/// interval at or below it, the buckets starting offset past the multiples
/// (an ES histogram's offset; 0 for none).
fn histogram_key(v: f64, interval: f64, offset: f64) -> i64 {
    (((v - offset) / interval).floor() as i64).saturating_mul(interval as i64).saturating_add(offset as i64)
}

/// Fast path for `histogram` with only metric sub-aggs (sum/min/max/avg/
/// value_count/stats). Builds row->Scalar maps per field using the collection
/// sort_cache (which is invalidated on writes), then does a single pass
/// over the matching rows. Turns a quadratic (buckets x metrics x unique
/// values) scan into a linear one.
///
/// Returns `Ok(None)` if this specializer can't handle the request; the
/// caller falls back to the generic path.
fn try_histogram_metric_fast(
    sets: &[(Arc<Collection>, roaring::RoaringBitmap)],
    hist_field: &str,
    interval: f64,
    offset: f64,
    subs: &[AggRequest],
) -> Result<Option<AggResult>> {
    if !(interval > 0.0) { return Ok(None); }
    // All subs must be simple metric without their own sub-aggs.
    #[derive(Clone, Copy)]
    enum MetricKind { Sum, Min, Max, Avg, Count, Stats }
    let mut sub_plans: Vec<(String, MetricKind, String)> = Vec::with_capacity(subs.len());
    for s in subs {
        if !s.subs.is_empty() { return Ok(None); }
        let (k, f) = match &s.kind {
            AggKind::Sum { field }        => (MetricKind::Sum,   field.clone()),
            AggKind::Min { field }        => (MetricKind::Min,   field.clone()),
            AggKind::Max { field }        => (MetricKind::Max,   field.clone()),
            AggKind::Avg { field }        => (MetricKind::Avg,   field.clone()),
            AggKind::ValueCount { field } => (MetricKind::Count, field.clone()),
            AggKind::Stats { field }      => (MetricKind::Stats, field.clone()),
            _ => return Ok(None),
        };
        sub_plans.push((s.name.clone(), k, f));
    }

    let iv = interval as i64;
    if iv <= 0 { return Ok(None); }

    // Per-bucket accumulators.
    let mut doc_count: AHashMap<i64, u64> = AHashMap::new();
    // (name_idx) -> bucket -> its values
    let mut sub_acc: Vec<AHashMap<i64, Stats>> =
        sub_plans.iter().map(|_| AHashMap::new()).collect();

    for (col, bm) in sets {
        if bm.is_empty() { continue; }
        // Need histogram field indexed so we can get row->Scalar.
        if col.index.field_type(hist_field).is_none() { return Ok(None); }
        for (_, _, f) in &sub_plans {
            if col.index.field_type(f).is_none() { return Ok(None); }
        }
        let (hist_map, _, _) = build_sort_cache(col, hist_field);
        let sub_maps: Vec<_> = sub_plans.iter()
            .map(|(_, _, f)| build_sort_cache(col, f).0)
            .collect();

        for r in bm.iter() {
            let Some(hv) = hist_map.get(&r).and_then(scalar_to_f64) else { continue; };
            let key = histogram_key(hv, interval, offset);
            *doc_count.entry(key).or_default() += 1;
            for (i, sub_map) in sub_maps.iter().enumerate() {
                let Some(sv) = sub_map.get(&r).and_then(scalar_to_f64) else { continue; };
                sub_acc[i].entry(key).or_default().add(sv, 1);
            }
        }
    }

    let mut keys: Vec<i64> = doc_count.keys().copied().collect();
    keys.sort();
    let mut buckets = Vec::with_capacity(keys.len());
    for k in keys {
        let count = doc_count[&k];
        let mut subs_out: AHashMap<String, AggResult> = AHashMap::new();
        for (i, (name, kind, _)) in sub_plans.iter().enumerate() {
            let stats = sub_acc[i].get(&k).copied().unwrap_or_default();
            let result = match kind {
                MetricKind::Sum => AggResult::Metric(Some(stats.sum)),
                MetricKind::Min => AggResult::Metric(stats.min()),
                MetricKind::Max => AggResult::Metric(stats.max()),
                MetricKind::Avg => AggResult::Metric(stats.avg()),
                MetricKind::Count => AggResult::Long(stats.count),
                MetricKind::Stats => AggResult::Stats(stats),
            };
            subs_out.insert(name.clone(), result);
        }
        buckets.push(Bucket {
            key: serde_json::json!(k),
            key_as_string: None,
            doc_count: count,
            subs: subs_out,
        });
    }
    Ok(Some(AggResult::Buckets(buckets)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_interpolates_between_values() {
        // 1, 2, 3, 4 as counts of distinct values
        let mut c = vec![(4.0, 1), (1.0, 1), (3.0, 1), (2.0, 1)];
        assert_eq!(weighted_percentile(&mut c, 50.0), Some(2.5));
        assert_eq!(weighted_percentile(&mut c, 0.0), Some(1.0));
        assert_eq!(weighted_percentile(&mut c, 100.0), Some(4.0));
        // 10 copies of 1 and one 100: the median is 1, p99 near the top
        let mut d = vec![(1.0, 10), (100.0, 1)];
        assert_eq!(weighted_percentile(&mut d, 50.0), Some(1.0));
        assert!((weighted_percentile(&mut d, 99.0).unwrap() - 90.1).abs() < 1e-9);
        assert_eq!(weighted_percentile(&mut [], 50.0), None);
    }

    #[test]
    fn percent_keys_and_order_keys_match_es() {
        assert_eq!(percent_key(95.0), "95.0");
        assert_eq!(percent_key(99.9), "99.9");
        assert_eq!(split_order_key("m0[95.0]", |_| false), ("m0", Some("95.0")));
        assert_eq!(split_order_key("m0", |_| true), ("m0", None));
        assert_eq!(split_order_key("a.b.sum", |s| s == "a.b"), ("a.b", Some("sum")));
        assert_eq!(split_order_key("source.bytes", |s| s == "source.bytes"), ("source.bytes", None));
        let res = AggResult::Percentiles(vec![(50.0, Some(3.0)), (95.0, Some(9.0))]);
        assert_eq!(metric_order_value(&res, Some("95.0")), Some(9.0));
        assert_eq!(metric_order_value(&res, None), Some(3.0));
    }

    #[test]
    fn stats_answers_and_orders_by_each_value() {
        let mut s = Stats::default();
        assert_eq!(AggResult::Stats(s).into_json(), serde_json::json!({ "count": 0, "min": null, "max": null, "avg": null, "sum": 0.0 }));
        assert_eq!(metric_order_value(&AggResult::Stats(s), Some("min")), Some(f64::NEG_INFINITY));
        s.add(2.0, 3);
        s.add(6.0, 1);
        let res = AggResult::Stats(s);
        assert_eq!(res.clone().into_json(), serde_json::json!({ "count": 4, "min": 2.0, "max": 6.0, "avg": 3.0, "sum": 12.0 }));
        for (which, want) in [("count", 4.0), ("min", 2.0), ("max", 6.0), ("avg", 3.0), ("sum", 12.0)] {
            assert_eq!(metric_order_value(&res, Some(which)), Some(want));
        }
        // ES refuses to order by stats without saying which value
        assert_eq!(metric_order_value(&res, None), None);
        let specs = compile_aggs(&serde_json::json!({ "s": { "stats": { "field": "network.bytes" } } })).unwrap();
        assert!(matches!(&specs[0].kind, AggKind::Stats { field } if field == "network.bytes"));
    }

    #[test]
    fn order_is_an_object_or_an_array_of_them() {
        assert_eq!(parse_order(&serde_json::json!({ "order": { "m": "asc" } })), vec![("m".to_string(), true)]);
        assert_eq!(parse_order(&serde_json::json!({ "order": [{ "m_has": "desc" }, { "m[95.0]": "asc" }] })),
                   vec![("m_has".to_string(), false), ("m[95.0]".to_string(), true)]);
        assert!(parse_order(&serde_json::json!({})).is_empty());
    }

    const HAS_VALUE: &str = "doc.containsKey(params.f) && doc[params.f].size() > 0 ? 1 : 0";

    #[test]
    fn the_has_value_script_is_the_only_max_script() {
        let has = serde_json::json!({ "max": { "script": { "source": HAS_VALUE, "params": { "f": "network.bytes" } } } });
        let specs = compile_aggs(&serde_json::json!({ "m_has": has })).unwrap();
        assert!(matches!(&specs[0].kind, AggKind::HasValue { field } if field == "network.bytes"));
        let other = serde_json::json!({ "m": { "max": { "script": { "source": "doc['x'].value * 2" } } } });
        assert!(compile_aggs(&other).is_err());
    }

    #[test]
    fn has_value_first_ranks_buckets_with_no_values_last() {
        let dir = std::env::temp_dir().join(format!("arkimedb-aggs-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = arkimedb_core::config::Config { data_dir: dir.clone(), ..Default::default() };
        let engine = arkimedb_storage::Engine::open(config).unwrap();
        let docs = [serde_json::json!({ "port": 1, "bytes": 100 }), serde_json::json!({ "port": 2, "bytes": 50 }), serde_json::json!({ "port": 3 })];
        let ops = docs.iter().enumerate().map(|(i, d)| arkimedb_storage::BulkOp {
            collection: None,
            kind: arkimedb_storage::BulkKind::Index { id: Some(i.to_string()), source: d.clone(), force_version: None },
        }).collect();
        engine.bulk_write(Some("t"), ops).unwrap();
        engine.refresh(Some("t")).unwrap();
        let cols = engine.resolve("t").unwrap();
        let has = serde_json::json!({ "max": { "script": { "source": HAS_VALUE, "params": { "f": "bytes" } } } });

        // port 3 has no bytes, so its avg/min/max is null; it ranks last whichever way
        for bucket in ["terms", "histogram"] {
            for (op, order_dir, want) in [("avg", "desc", [1, 2, 3]), ("avg", "asc", [2, 1, 3]), ("max", "asc", [2, 1, 3]), ("min", "desc", [1, 2, 3])] {
                let mut b = serde_json::json!({ "field": "port", "order": [{ "m_has": "desc" }, { "m": order_dir }] });
                if bucket == "histogram" { b["interval"] = serde_json::json!(1); }
                let mut sub = serde_json::Map::new();
                sub.insert(op.into(), serde_json::json!({ "field": "bytes" }));
                let mut agg = serde_json::Map::new();
                agg.insert(bucket.into(), b);
                agg.insert("aggs".into(), serde_json::json!({ "m": sub, "m_has": has }));
                let specs = compile_aggs(&serde_json::json!({ "a": agg })).unwrap();
                let out = run_aggs(&cols, &serde_json::json!({ "match_all": {} }), &specs).unwrap().into_json_map();
                let buckets = out["a"]["buckets"].as_array().unwrap();
                let keys: Vec<i64> = buckets.iter().map(|x| x["key"].as_f64().unwrap() as i64).collect();
                assert_eq!(keys, want, "{bucket} {op} {order_dir}");
                let has_values: Vec<f64> = buckets.iter().map(|x| x["m_has"]["value"].as_f64().unwrap()).collect();
                assert_eq!(has_values, [1.0, 1.0, 0.0], "{bucket} {op} {order_dir}");
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    // a small "t" collection of the given docs, for running aggs on
    fn test_cols(name: &str, docs: &[J]) -> (std::path::PathBuf, Vec<Arc<Collection>>) {
        let dir = std::env::temp_dir().join(format!("arkimedb-aggs-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = arkimedb_core::config::Config { data_dir: dir.clone(), ..Default::default() };
        let engine = arkimedb_storage::Engine::open(config).unwrap();
        let ops = docs.iter().enumerate().map(|(i, d)| arkimedb_storage::BulkOp {
            collection: None,
            kind: arkimedb_storage::BulkKind::Index { id: Some(i.to_string()), source: d.clone(), force_version: None },
        }).collect();
        engine.bulk_write(Some("t"), ops).unwrap();
        engine.refresh(Some("t")).unwrap();
        (dir, engine.resolve("t").unwrap())
    }

    fn bucket_keys(cols: &[Arc<Collection>], agg: J) -> Vec<(String, u64)> {
        let specs = compile_aggs(&serde_json::json!({ "a": agg })).unwrap();
        let out = run_aggs(cols, &serde_json::json!({ "match_all": {} }), &specs).unwrap().into_json_map();
        out["a"]["buckets"].as_array().unwrap().iter()
            .map(|b| (term_string(&b["key"]), b["doc_count"].as_u64().unwrap())).collect()
    }

    fn sessions() -> Vec<J> {
        let s = |src: &str, dst: &str, port: u64, bytes: u64| serde_json::json!({
            "source": { "ip": src }, "destination": { "ip": dst, "port": port }, "network": { "bytes": bytes } });
        vec![s("10.0.0.1", "10.0.0.2", 80, 10), s("10.0.0.1", "10.0.0.2", 80, 10), s("10.0.0.3", "10.0.0.2", 80, 10),
             s("10.0.0.3", "10.0.0.4", 53, 500), s("10.0.0.4", "10.0.0.4", 53, 1)]
    }

    #[test]
    fn script_terms_follow_the_order() {
        let (dir, cols) = test_cols("script-order", &sessions());
        let ip_port = "if (doc['destination.port'].size() == 0) { return []; } return [doc['destination.ip'].value + '_' + doc['destination.port'].value];";
        let all_ip = "if (doc['source.ip'].size() == 0) { return []; } return [doc['source.ip'].value, doc['destination.ip'].value];";
        let agg = |src: &str, order: J, size: u64| serde_json::json!({
            "terms": { "script": { "source": src, "lang": "painless" }, "size": size, "order": order },
            "aggs": { "m0": { "sum": { "field": "network.bytes" } } } });
        let kv = |v: &[(&str, u64)]| v.iter().map(|(k, n)| (k.to_string(), *n)).collect::<Vec<_>>();
        // by count (the default), by the bytes sum, and by key
        assert_eq!(bucket_keys(&cols, agg(ip_port, serde_json::json!({ "_count": "desc" }), 5)), kv(&[("10.0.0.2_80", 3), ("10.0.0.4_53", 2)]));
        assert_eq!(bucket_keys(&cols, agg(ip_port, serde_json::json!({ "m0": "desc" }), 1)), kv(&[("10.0.0.4_53", 2)]));
        assert_eq!(bucket_keys(&cols, agg(ip_port, serde_json::json!([{ "m0": "asc" }]), 5)), kv(&[("10.0.0.2_80", 3), ("10.0.0.4_53", 2)]));
        assert_eq!(bucket_keys(&cols, agg(all_ip, serde_json::json!({ "m0": "desc" }), 2)), kv(&[("10.0.0.3", 2), ("10.0.0.4", 2)]));
        assert_eq!(bucket_keys(&cols, agg(all_ip, serde_json::json!({ "_key": "asc" }), 2)), kv(&[("10.0.0.1", 2), ("10.0.0.2", 3)]));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn all_ip_counts_a_doc_from_an_ip_to_itself_once() {
        let (dir, cols) = test_cols("all-ip-self", &sessions());
        let all_ip = "if (doc['source.ip'].size() == 0) { return []; } return [doc['source.ip'].value, doc['destination.ip'].value];";
        let got = bucket_keys(&cols, serde_json::json!({ "terms": { "script": { "source": all_ip }, "size": 10 } }));
        // 10.0.0.4 is in two docs, one of them to itself
        assert!(got.contains(&("10.0.0.4".to_string(), 2)), "{got:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn terms_include_and_exclude_keep_only_those_terms() {
        let (dir, cols) = test_cols("include", &sessions());
        let terms = |extra: J| {
            let mut t = serde_json::json!({ "field": "destination.ip", "size": 10 });
            for (k, v) in extra.as_object().unwrap() { t[k] = v.clone(); }
            serde_json::json!({ "terms": t })
        };
        let kv = |v: &[(&str, u64)]| v.iter().map(|(k, n)| (k.to_string(), *n)).collect::<Vec<_>>();
        assert_eq!(bucket_keys(&cols, terms(serde_json::json!({ "include": ["10.0.0.4", "10.9.9.9"] }))), kv(&[("10.0.0.4", 2)]));
        assert_eq!(bucket_keys(&cols, terms(serde_json::json!({ "exclude": ["10.0.0.2"] }))), kv(&[("10.0.0.4", 2)]));
        assert_eq!(bucket_keys(&cols, serde_json::json!({ "terms": { "field": "destination.port", "include": [53] } })), kv(&[("53", 2)]));
        // the other include forms are refused, not ignored
        assert!(compile_aggs(&serde_json::json!({ "a": terms(serde_json::json!({ "include": "10.*" })) })).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
