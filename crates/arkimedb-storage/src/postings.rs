//! In-memory + persisted posting lists (roaring bitmaps per (field, value) key).

use ahash::AHashMap;
use parking_lot::{RwLock, RwLockReadGuard};
use roaring::RoaringBitmap;

use arkimedb_core::{Scalar, FieldType};
use crate::codec;

#[derive(Default)]
pub struct PostingsIndex {
    /// key bytes (from `codec::encode_key`) -> bitmap of row ids
    pub(crate) map: RwLock<AHashMap<Vec<u8>, RoaringBitmap>>,
    /// `field name -> bitmap of row ids where field exists`
    pub(crate) exists: RwLock<AHashMap<String, RoaringBitmap>>,
    /// `(field, FieldType)` observed at ingest (for term iteration per field).
    pub(crate) fields: RwLock<AHashMap<String, FieldType>>,
    /// Per-field values list (kept only for keyword-ish fields to support wildcard/regex/terms).
    /// Map: field -> (scalar -> bitmap). Keyword/IP/timestamp/int stored here.
    pub(crate) per_field: RwLock<AHashMap<String, Vec<Scalar>>>,
    /// key bytes -> row id -> how many more times than once the row holds
    /// the value (`[4.41, 4.41]`). The bitmaps only say which rows hold a
    /// value, but ES's sum/avg/value_count/percentiles count every value.
    /// Text tokens are left out, nothing counts them.
    pub(crate) repeats: RwLock<AHashMap<Vec<u8>, AHashMap<u32, u32>>>,
    /// A query reads the index many times, once for each of its values. It
    /// holds this so an updated row can't go from a value it hasn't read yet
    /// to one it already has, and match neither. Only `replace_row` writes it.
    /// LOCK ORDER: before every other lock here.
    replacing: RwLock<()>,
}

impl PostingsIndex {
    pub fn new() -> Self { Self::default() }

    pub fn insert(&self, field: &str, ft: FieldType, values: &[Scalar], row_id: u32) {
        if values.is_empty() { return; }
        self.fields.write().insert(field.to_string(), ft);
        {
            let mut ex = self.exists.write();
            ex.entry(field.to_string()).or_default().insert(row_id);
        }
        // LOCK ORDER: acquire `per_field` before `map`, matching
        // `for_each_value` (reader). A reverse order here would create an
        // AB-BA deadlock with concurrent readers.
        let mut pf = self.per_field.write();
        let mut map = self.map.write();
        let pf_entry = pf.entry(field.to_string()).or_default();
        let mut extra: AHashMap<Vec<u8>, u32> = AHashMap::new();
        for s in values {
            let k = codec::encode_key(field, s);
            // Only track the scalar in per_field the *first* time we see
            // this (field, value). `entry.is_empty()` is wrong after a
            // remove_row() drains the bitmap — re-inserting would duplicate
            // the scalar in per_field, causing double-counting in
            // terms-aggregation-style walks (see for_each_value).
            let first_time = !map.contains_key(&k);
            let entry = map.entry(k).or_default();
            if first_time { pf_entry.push(s.clone()); }
            if !entry.insert(row_id) && ft != FieldType::Text {
                *extra.entry(codec::encode_key(field, s)).or_default() += 1;
            }
        }
        if !extra.is_empty() {
            let mut rep = self.repeats.write();
            for (k, n) in extra { *rep.entry(k).or_default().entry(row_id).or_default() += n; }
        }
    }

    /// ES maps a string field it hasn't seen as text with a keyword copy,
    /// `x.keyword`; arkimedb maps it as keyword. So `x.keyword`, when it was
    /// never indexed itself, reads keyword `x`. Unlike ES a value past the
    /// copy's `ignore_above` (256) is still found.
    fn resolve<'a>(&self, field: &'a str) -> &'a str {
        if let Some(base) = field.strip_suffix(".keyword") {
            let fields = self.fields.read();
            if !fields.contains_key(field) && fields.get(base).is_some_and(|t| *t != FieldType::Text) {
                return base;
            }
        }
        field
    }

    pub fn get(&self, field: &str, s: &Scalar) -> RoaringBitmap {
        let k = codec::encode_key(self.resolve(field), s);
        self.map.read().get(&k).cloned().unwrap_or_default()
    }

    pub fn exists_bm(&self, field: &str) -> RoaringBitmap {
        let field = self.resolve(field);
        self.exists.read().get(field).cloned().unwrap_or_default()
    }

    pub fn mark_exists(&self, field: &str, row_id: u32) {
        let mut ex = self.exists.write();
        ex.entry(field.to_string()).or_default().insert(row_id);
    }

    pub fn field_type(&self, field: &str) -> Option<FieldType> {
        let field = self.resolve(field);
        self.fields.read().get(field).copied()
    }

    /// Stream (value, bitmap) pairs for a field — used by terms aggregation,
    /// wildcard/regex matching, range scans.
    pub fn for_each_value<F: FnMut(&Scalar, &RoaringBitmap)>(&self, field: &str, mut f: F) {
        let field = self.resolve(field);
        let pf = self.per_field.read();
        let Some(values) = pf.get(field) else { return; };
        let map = self.map.read();
        for s in values {
            let k = codec::encode_key(field, s);
            if let Some(bm) = map.get(&k) { f(s, bm); }
        }
    }

    /// Like `for_each_value`, but also hands how many times the rows of
    /// `rows` hold the value, counting a value a row repeats each time (ES
    /// doc values keep the repeats for sum, avg, value_count, percentiles).
    pub fn for_each_value_count<F: FnMut(&Scalar, u64)>(&self, field: &str, rows: &RoaringBitmap, mut f: F) {
        let field = self.resolve(field);
        let pf = self.per_field.read();
        let Some(values) = pf.get(field) else { return; };
        let map = self.map.read();
        let rep = self.repeats.read();
        for s in values {
            let k = codec::encode_key(field, s);
            let Some(bm) = map.get(&k) else { continue; };
            let mut n = bm.intersection_len(rows);
            if n == 0 { continue; }
            if let Some(r) = rep.get(&k) {
                if (r.len() as u64) < n {
                    n += r.iter().filter(|(row, _)| rows.contains(**row)).map(|(_, c)| *c as u64).sum::<u64>();
                } else {
                    n += (bm & rows).iter().filter_map(|row| r.get(&row)).map(|c| *c as u64).sum::<u64>();
                }
            }
            f(s, n);
        }
    }

    pub fn all_fields(&self) -> Vec<(String, FieldType)> {
        self.fields.read().iter().map(|(k, v)| (k.clone(), *v)).collect()
    }

    /// No row is replaced while the guard is held. Don't take it inside a
    /// `for_each_value` closure, or twice.
    pub fn hold_rows(&self) -> RwLockReadGuard<'_, ()> { self.replacing.read() }

    /// Remove `row_id` from all posting lists / exists bitmaps.
    pub fn remove_row(&self, row_id: u32) { self.replace_row(row_id, Self::new()); }

    /// Swap what `row_id` has for what it has in `new`, an index of only that
    /// row. A reader sees the row before or after, never without its values.
    pub fn replace_row(&self, row_id: u32, new: Self) {
        let _replacing = self.replacing.write();
        self.fields.write().extend(new.fields.into_inner());
        let mut pf = self.per_field.write();
        let mut map = self.map.write();
        let mut ex = self.exists.write();
        let mut rep = self.repeats.write();

        for bm in map.values_mut() { bm.remove(row_id); }
        for bm in ex.values_mut() { bm.remove(row_id); }
        rep.retain(|_, r| { r.remove(&row_id); !r.is_empty() });

        for (field, values) in new.per_field.into_inner() {
            let known = pf.entry(field.clone()).or_default();
            for s in values {
                // a value is only listed once, see insert
                map.entry(codec::encode_key(&field, &s)).or_insert_with(|| { known.push(s); RoaringBitmap::new() }).insert(row_id);
            }
        }
        for field in new.exists.into_inner().into_keys() { ex.entry(field).or_default().insert(row_id); }
        for (k, r) in new.repeats.into_inner() { rep.entry(k).or_default().extend(r); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn counts(ix: &PostingsIndex, rows: &[u32]) -> Vec<(f64, u64)> {
        let bm: RoaringBitmap = rows.iter().copied().collect();
        let mut out = Vec::new();
        ix.for_each_value_count("x", &bm, |s, n| if let Scalar::F64(v) = s { out.push((*v, n)) });
        out.sort_by(|a, b| a.0.total_cmp(&b.0));
        out
    }

    #[test]
    fn a_value_a_row_repeats_counts_each_time() {
        let ix = PostingsIndex::new();
        let f = |v: &[f64]| v.iter().map(|x| Scalar::F64(*x)).collect::<Vec<_>>();
        ix.insert("x", FieldType::F64, &f(&[1.0, 1.0, 4.0]), 1);
        ix.insert("x", FieldType::F64, &f(&[1.0]), 2);
        ix.insert("x", FieldType::F64, &f(&[4.0, 4.0, 4.0]), 3);
        assert_eq!(counts(&ix, &[1, 2, 3]), vec![(1.0, 3), (4.0, 4)]);
        assert_eq!(counts(&ix, &[2, 3]), vec![(1.0, 1), (4.0, 3)]);
        assert_eq!(counts(&ix, &[2]), vec![(1.0, 1)]);
        // a reindexed row drops its old repeats
        ix.remove_row(1);
        ix.insert("x", FieldType::F64, &f(&[1.0]), 1);
        assert_eq!(counts(&ix, &[1, 2, 3]), vec![(1.0, 2), (4.0, 3)]);
        ix.remove_row(3);
        assert!(ix.repeats.read().is_empty());
    }

    #[test]
    fn a_replaced_row_has_only_its_new_values() {
        let row = |fields: &[(&str, &[f64])]| {
            let ix = PostingsIndex::new();
            for (field, v) in fields { ix.insert(field, FieldType::F64, &v.iter().map(|x| Scalar::F64(*x)).collect::<Vec<_>>(), 1); }
            ix
        };
        let ix = row(&[("x", &[1.0, 2.0]), ("gone", &[7.0])]);
        ix.insert("x", FieldType::F64, &[Scalar::F64(2.0)], 2);
        ix.replace_row(1, row(&[("x", &[2.0, 3.0, 3.0]), ("new", &[9.0])]));
        assert_eq!(counts(&ix, &[1]), vec![(2.0, 1), (3.0, 2)]);
        assert_eq!(counts(&ix, &[2]), vec![(2.0, 1)]);
        assert!(ix.exists_bm("gone").is_empty());
        assert!(ix.exists_bm("new").contains(1));
        assert_eq!(ix.field_type("new"), Some(FieldType::F64));
        // 1.0 is still listed once if it comes back
        ix.replace_row(1, row(&[("x", &[1.0])]));
        assert_eq!(counts(&ix, &[1, 2]), vec![(1.0, 1), (2.0, 1)]);
    }
}
