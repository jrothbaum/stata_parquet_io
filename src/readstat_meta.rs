//! Stata metadata for SAS and SPSS input.
//!
//! readstat files carry variable labels, value labels (SPSS) and display
//! formats in their header. This module turns that header into the same
//! `StataMetadataEnvelope` that `statametadata` Parquet footers produce, so
//! pq.ado's existing apply block (driven by the pq_meta_* macros) labels
//! the loaded variables without any format-specific code.
//!
//! It also fixes SPSS period dates. SPSS stores MOYR (month-year), QYR
//! (quarter-year) and WKYR (week-year) values as seconds since 14 Oct 1582,
//! like its daily dates, but readstat only recognizes the daily formats.
//! Those columns are converted here to Stata %tm / %tq counts, or to a
//! daily date for WKYR (SPSS and Stata number weeks differently).

use std::collections::BTreeMap;
use std::path::Path;

use polars::prelude::*;
use polars_readstat_rs::{readstat_metadata_json, ReadStatFormat};
use serde_json::Value;

use crate::read::InputFormat;
use crate::stata_metadata::{StataMetadataEnvelope, VariableMetadata};

/// Days from 14 Oct 1582 (the SPSS epoch) to 01 Jan 1970 (the Polars Date epoch).
const SPSS_TO_UNIX_DAYS: i64 = 141_428;
const SECONDS_PER_DAY: f64 = 86_400.0;

// SPSS print-format type codes (see the SPSS system-file format spec).
const SPSS_FMT_WKYR: i64 = 30;
const SPSS_FMT_MOYR: i64 = 28;
const SPSS_FMT_QYR: i64 = 29;

/// Stata limits for value-label codes: integers in this range.
const STATA_LABEL_MIN: f64 = -2_147_483_647.0;
const STATA_LABEL_MAX: f64 = 2_147_483_620.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpssPeriod {
    Week,
    Month,
    Quarter,
}

#[derive(Clone, Debug, Default)]
pub struct ReadstatInfo {
    pub envelope: StataMetadataEnvelope,
    /// SPSS columns whose seconds must be converted to a Stata period.
    pub periods: Vec<(String, SpssPeriod)>,
}

impl ReadstatInfo {
    pub fn has_transforms(&self) -> bool {
        !self.periods.is_empty()
    }
}

fn readstat_format(input_format: InputFormat) -> Option<ReadStatFormat> {
    match input_format {
        InputFormat::Sas => Some(ReadStatFormat::Sas),
        InputFormat::Spss => Some(ReadStatFormat::Spss),
        _ => None,
    }
}

/// The file whose header describes `path`: the path itself, or for a glob
/// the first match (files read together are expected to share a layout,
/// as with Parquet footers).
fn representative_file(path: &str) -> Option<String> {
    if Path::new(path).is_file() {
        return Some(path.to_string());
    }
    let pattern = path.replace('\\', "/").replace("**.", "**/*.");
    let mut files: Vec<_> = glob::glob(&pattern).ok()?.filter_map(Result::ok).collect();
    files.sort();
    files.first().map(|p| p.to_string_lossy().to_string())
}

/// Reads the header of a SAS/SPSS input. Returns None for other formats or
/// an unreadable header: metadata is best-effort and never blocks a read.
pub fn readstat_info(path: &str, input_format: InputFormat, keep_values: bool) -> Option<ReadstatInfo> {
    let format = readstat_format(input_format)?;
    let file = representative_file(path)?;
    let json = readstat_metadata_json(&file, Some(format)).ok()?;
    let meta: Value = serde_json::from_str(&json).ok()?;
    Some(match input_format {
        InputFormat::Spss => spss_info(&meta, keep_values),
        _ => sas_info(&meta),
    })
}

fn non_empty_str(v: Option<&Value>) -> Option<String> {
    let s = v?.as_str()?.trim_end();
    if s.trim().is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

fn sas_info(meta: &Value) -> ReadstatInfo {
    let mut info = ReadstatInfo::default();
    info.envelope.version = 1;
    for col in meta.get("columns").and_then(Value::as_array).into_iter().flatten() {
        let Some(name) = col.get("name").and_then(Value::as_str) else { continue };
        if let Some(label) = non_empty_str(col.get("label")) {
            info.envelope.variables.insert(
                name.to_string(),
                VariableMetadata { label: Some(label), ..Default::default() },
            );
        }
    }
    info
}

fn spss_info(meta: &Value, keep_values: bool) -> ReadstatInfo {
    let mut info = ReadstatInfo::default();
    info.envelope.version = 1;
    info.envelope.dataset_label = non_empty_str(meta.get("file_label"));

    // SPSS label-set names are not always valid Stata names, and two sets can
    // collapse to the same sanitized name: map each original name once.
    let mut stata_label_names: BTreeMap<String, String> = BTreeMap::new();

    for var in meta.get("variables").and_then(Value::as_array).into_iter().flatten() {
        let Some(name) = var.get("name").and_then(Value::as_str) else { continue };
        let is_numeric = var.get("type").and_then(Value::as_str) == Some("Numeric");
        let mut vm = VariableMetadata {
            label: non_empty_str(var.get("label")),
            ..Default::default()
        };

        if is_numeric {
            match var.get("format_type").and_then(Value::as_i64) {
                Some(SPSS_FMT_MOYR) => {
                    info.periods.push((name.to_string(), SpssPeriod::Month));
                    vm.format = Some("%tm".to_string());
                }
                Some(SPSS_FMT_QYR) => {
                    info.periods.push((name.to_string(), SpssPeriod::Quarter));
                    vm.format = Some("%tq".to_string());
                }
                Some(SPSS_FMT_WKYR) => {
                    info.periods.push((name.to_string(), SpssPeriod::Week));
                }
                _ => {}
            }
        }

        // Value labels only attach when the codes are loaded as numbers.
        // Stata labels numeric variables only, with integer codes.
        if keep_values && is_numeric {
            if let (Some(set_name), Some(labels)) = (
                var.get("value_label").and_then(Value::as_str),
                var.get("value_labels").and_then(Value::as_object),
            ) {
                let defn: BTreeMap<String, String> = labels
                    .iter()
                    .filter_map(|(code, text)| {
                        let v: f64 = code.parse().ok()?;
                        if v.fract() != 0.0 || !(STATA_LABEL_MIN..=STATA_LABEL_MAX).contains(&v) {
                            return None;
                        }
                        Some(((v as i64).to_string(), text.as_str()?.to_string()))
                    })
                    .collect();
                if !defn.is_empty() {
                    let next_index = stata_label_names.len();
                    let stata_name = stata_label_names
                        .entry(set_name.to_string())
                        .or_insert_with(|| unique_label_name(set_name, next_index, &info.envelope))
                        .clone();
                    info.envelope.value_labels.entry(stata_name.clone()).or_insert(defn);
                    vm.value_label = Some(stata_name);
                }
            }
        }

        if vm.label.is_some() || vm.value_label.is_some() || vm.format.is_some() {
            info.envelope.variables.insert(name.to_string(), vm);
        }
    }
    info
}

/// A valid Stata name (letters, digits, underscore; not starting with a
/// digit; at most 32 characters) for an SPSS label set, distinct from the
/// names already used.
fn unique_label_name(raw: &str, index: usize, envelope: &StataMetadataEnvelope) -> String {
    let mut name: String = raw
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .take(32)
        .collect();
    if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
        name = format!("_{}", name).chars().take(32).collect();
    }
    if envelope.value_labels.contains_key(&name) {
        let suffix = format!("_{}", index + 1);
        name = name.chars().take(32 - suffix.len()).collect::<String>() + &suffix;
    }
    name
}

fn spss_seconds_to_date(name: &str) -> Expr {
    ((col(name).cast(DataType::Float64) / lit(SECONDS_PER_DAY)).floor()
        - lit(SPSS_TO_UNIX_DAYS as f64))
        .cast(DataType::Int32)
        .cast(DataType::Date)
}

fn period_expr(name: &str, period: SpssPeriod) -> Expr {
    let date = spss_seconds_to_date(name);
    let years_since_1960 = date.clone().dt().year().cast(DataType::Int32) - lit(1960i32);
    match period {
        SpssPeriod::Week => date,
        SpssPeriod::Month => {
            years_since_1960 * lit(12i32) + date.dt().month().cast(DataType::Int32) - lit(1i32)
        }
        SpssPeriod::Quarter => {
            years_since_1960 * lit(4i32) + date.dt().quarter().cast(DataType::Int32) - lit(1i32)
        }
    }
    .alias(name)
}

/// Applies the SPSS period conversions to the columns of `lf` that need them.
pub fn apply_transforms(mut lf: LazyFrame, info: Option<&ReadstatInfo>) -> PolarsResult<LazyFrame> {
    let Some(info) = info.filter(|i| i.has_transforms()) else {
        return Ok(lf);
    };
    let schema = lf.collect_schema()?;
    let exprs: Vec<Expr> = info
        .periods
        .iter()
        .filter(|(name, _)| {
            schema.get(name.as_str()).is_some_and(|dt| dt.is_primitive_numeric())
        })
        .map(|(name, period)| period_expr(name, *period))
        .collect();
    Ok(if exprs.is_empty() { lf } else { lf.with_columns(exprs) })
}

pub fn apply_transforms_to_batch(batch: DataFrame, info: Option<&ReadstatInfo>) -> PolarsResult<DataFrame> {
    if !info.is_some_and(|i| i.has_transforms()) {
        return Ok(batch);
    }
    apply_transforms(batch.lazy(), info)?.collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// SPSS seconds for a date given as days since 01jan1970.
    fn spss_seconds(unix_days: i64) -> f64 {
        (unix_days + SPSS_TO_UNIX_DAYS) as f64 * SECONDS_PER_DAY
    }

    #[test]
    fn converts_spss_period_seconds() {
        // 2020-02-01 = 18293, 2020-04-01 = 18353, 1960-01-01 = -3653 (+ 12:00 to check flooring).
        let df = df!(
            "m" => [Some(spss_seconds(18293)), None],
            "q" => [Some(spss_seconds(18353)), Some(spss_seconds(-3653) + 43_200.0)],
            "w" => [Some(spss_seconds(0)), None]
        )
        .unwrap();
        let info = ReadstatInfo {
            periods: vec![
                ("m".into(), SpssPeriod::Month),
                ("q".into(), SpssPeriod::Quarter),
                ("w".into(), SpssPeriod::Week),
            ],
            ..Default::default()
        };
        let out = apply_transforms_to_batch(df, Some(&info)).unwrap();
        // 2020m2 = 721, 2020q2 = 241, 1960q1 = 0 in Stata.
        assert_eq!(out.column("m").unwrap().i32().unwrap().get(0), Some(721));
        assert_eq!(out.column("m").unwrap().i32().unwrap().get(1), None);
        assert_eq!(out.column("q").unwrap().i32().unwrap().get(0), Some(241));
        assert_eq!(out.column("q").unwrap().i32().unwrap().get(1), Some(0));
        assert_eq!(out.column("w").unwrap().dtype(), &DataType::Date);
        assert_eq!(out.column("w").unwrap().date().unwrap().phys.get(0), Some(0));
    }

    #[test]
    fn spss_value_labels_keep_only_integer_codes() {
        let meta: Value = serde_json::from_str(
            r#"{"file_label":"  ","variables":[
                {"name":"x","type":"Numeric","label":"X var","value_label":"labels0",
                 "value_labels":{"1":"low","2":"high","2.5":"half"}},
                {"name":"s","type":"Str","value_label":"labels1","value_labels":{"a":"A"}}
            ]}"#,
        )
        .unwrap();
        let info = spss_info(&meta, true);
        assert_eq!(info.envelope.dataset_label, None);
        let x = &info.envelope.variables["x"];
        assert_eq!(x.label.as_deref(), Some("X var"));
        assert_eq!(x.value_label.as_deref(), Some("labels0"));
        let defn = &info.envelope.value_labels["labels0"];
        assert_eq!(defn.len(), 2);
        assert_eq!(defn["1"], "low");
        assert!(!info.envelope.variables.contains_key("s"));

        let info = spss_info(&meta, false);
        assert_eq!(info.envelope.variables["x"].value_label, None);
        assert!(info.envelope.value_labels.is_empty());
    }

    #[test]
    fn label_names_are_valid_stata_names() {
        let env = StataMetadataEnvelope::default();
        assert_eq!(unique_label_name("1bad name", 0, &env), "_1bad_name");
        assert_eq!(unique_label_name(&"a".repeat(40), 0, &env).len(), 32);
    }
}
