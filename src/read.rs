use std::path::Path;
use std::path::PathBuf;
use std::num::NonZeroUsize;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use rayon::prelude::*;
use polars::error::ErrString;
use polars::prelude::*;
use polars_sql::SQLContext;
use polars::datatypes::{AnyValue, TimeUnit};
use std::error::Error;
use serde_json::Value;
use std::collections::HashSet;
use glob::glob;
use regex::Regex;
use polars_readstat_rs::{
    readstat_batch_iter,
    readstat_metadata_json,
    readstat_scan,
    ReadStatFormat,
    ScanOptions as ReadStatScanOptions,
};
use sqlparser::ast::{Expr as SqlExpr, Visit, Visitor};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::fast_cache::{self, FastCacheKey, parse_varlist};
use crate::mapping::ColumnInfo;
use crate::stata_interface::{
    display,
    set_macro,
    replace_number,
    replace_string,
    get_macro
};

use crate::utilities::{
    get_thread_count,
    get_thread_pool,
    ms,
    profile_timing_enabled,
    DAY_SHIFT_SAS_STATA,
    SEC_MICROSECOND,
    SEC_MILLISECOND,
    SEC_NANOSECOND,
    SEC_SHIFT_SAS_STATA
};

use crate::downcast::{apply_cast, apply_user_cast};
use crate::readstat_meta::{apply_transforms, apply_transforms_to_batch, readstat_info, ReadstatInfo};

fn adaptive_batch_size(requested_rows: usize, n_cols: usize, n_rows: usize) -> usize {
    if n_rows == 0 {
        return 1;
    }
    let requested = requested_rows.max(10_000);
    // Rough upper-bound estimate for mixed numeric/string workloads.
    let est_bytes_per_row = std::cmp::max(1, n_cols) * 16;
    let target_bytes = 64 * 1024 * 1024;
    let adaptive = (target_bytes / est_bytes_per_row).clamp(10_000, 1_000_000);
    requested.min(adaptive).min(n_rows)
}

fn infer_default_batch_size(
    n_cols: usize,
    n_rows: Option<usize>,
    metadata_row_count: Option<usize>,
) -> usize {
    let min_rows_floor = 1_000usize;
    let min_rows_cap = 10_000usize;
    let max_rows = 100_000usize;
    let target_cells = 2_000_000usize;
    let min_cells = 250_000usize;

    let n_cols = n_cols.max(1);
    let by_cols = (target_cells / n_cols).max(1);
    let mut batch = max_rows.min(by_cols);

    let total_rows = n_rows
        .filter(|rows| *rows > 0)
        .or_else(|| metadata_row_count.filter(|rows| *rows > 0));

    let min_rows_by_rows = if let Some(total_rows) = total_rows {
        batch = batch.min(total_rows);
        min_rows_floor.max(min_rows_cap.min(total_rows / 10))
    } else {
        min_rows_cap
    };

    let min_rows_by_cols =
        min_rows_floor.max(min_rows_cap.min((min_cells + n_cols - 1) / n_cols));
    let min_rows = min_rows_by_rows.min(min_rows_by_cols);

    min_rows.max(batch)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputFormat {
    Parquet,
    Sas,
    Spss,
    Csv,
}

impl InputFormat {
    pub fn from_str(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "" | "parquet" => Some(Self::Parquet),
            "sas" | "sas7bdat" => Some(Self::Sas),
            "spss" | "sav" | "zsav" => Some(Self::Spss),
            "csv" => Some(Self::Csv),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Sas => "sas",
            Self::Spss => "spss",
            Self::Csv => "csv",
        }
    }
}

fn parse_polars_debug_dtype(dtype: &str) -> Option<DataType> {
    match dtype {
        "Boolean" => Some(DataType::Boolean),
        "Int8" => Some(DataType::Int8),
        "Int16" => Some(DataType::Int16),
        "Int32" => Some(DataType::Int32),
        "Int64" => Some(DataType::Int64),
        "UInt8" => Some(DataType::UInt8),
        "UInt16" => Some(DataType::UInt16),
        "UInt32" => Some(DataType::UInt32),
        "UInt64" => Some(DataType::UInt64),
        "Float32" => Some(DataType::Float32),
        "Float64" => Some(DataType::Float64),
        "Date" => Some(DataType::Date),
        "Time" => Some(DataType::Time),
        "String" => Some(DataType::String),
        "Binary" => Some(DataType::Binary),
        "Null" => Some(DataType::Null),
        _ => {
            if dtype.starts_with("Datetime(") {
                let tu = if dtype.contains("Nanoseconds") {
                    TimeUnit::Nanoseconds
                } else if dtype.contains("Microseconds") {
                    TimeUnit::Microseconds
                } else if dtype.contains("Milliseconds") {
                    TimeUnit::Milliseconds
                } else {
                    return None;
                };
                Some(DataType::Datetime(tu, None))
            } else {
                None
            }
        }
    }
}

fn csv_schema_from_describe_macros() -> Option<SchemaRef> {
    let n_columns = get_macro("n_columns", false, None).parse::<usize>().ok()?;
    if n_columns == 0 {
        return None;
    }

    let mut fields: Vec<Field> = Vec::with_capacity(n_columns);
    for i in 1..=n_columns {
        let name = get_macro(&format!("name_{}", i), false, None);
        let dtype_str = get_macro(&format!("polars_type_{}", i), false, None);
        let dtype = parse_polars_debug_dtype(dtype_str.trim())?;
        fields.push(Field::new(name.into(), dtype));
    }

    Some(Arc::new(Schema::from_iter(fields)))
}

fn matched_vars_from_macros() -> Vec<String> {
    let count = get_macro("matched_var_count", false, None)
        .trim()
        .parse::<usize>()
        .unwrap_or(0);
    if count > 0 {
        let mut out = Vec::with_capacity(count);
        for i in 1..=count {
            let name = get_macro(&format!("matched_var_{}", i), false, None);
            if !name.trim().is_empty() {
                out.push(name);
            }
        }
        if !out.is_empty() {
            return out;
        }
    }

    // Backward-compatible fallback.
    get_macro("matched_vars", false, Some(1024 * 1024 * 10))
        .split_whitespace()
        .map(|s| s.to_string())
        .collect()
}

pub fn data_exists(path: &str) -> bool {
    let path_obj = Path::new(path);
    
    // display(&format!("=== DEBUG: Checking path: {}", path));
    // display(&format!("=== DEBUG: Path exists: {}", path_obj.exists()));
    // display(&format!("=== DEBUG: Is file: {}", path_obj.is_file()));
    // display(&format!("=== DEBUG: Is dir: {}", path_obj.is_dir()));
    
    // Check if it's a regular file
    if path_obj.exists() && path_obj.is_file() {
        //  display(&format!("=== DEBUG: Detected as regular file"));
        return true;
    }
    
    // Check if it's a hive partitioned directory with parquet files
    if path_obj.exists() && path_obj.is_dir() {
        //  display(&format!("=== DEBUG: Detected as directory, checking for hive structure"));
        let result = has_parquet_files_in_hive_structure(path);
        //  display(&format!("=== DEBUG: Hive structure check result: {}", result));
        return result;
    }
    
    // Check if it's a glob pattern that matches files
    //  display(&format!("=== DEBUG: Checking as glob pattern"));
    let result = is_valid_glob_pattern(path);
    //  display(&format!("=== DEBUG: Glob pattern check result: {}", result));
    result
}

fn has_parquet_files_in_hive_structure(dir_path: &str) -> bool {
    let mut glob_pattern = String::from(dir_path);
    
    // Remove trailing slash if present
    if glob_pattern.ends_with('/') {
        glob_pattern.pop();
    }
    
    // Normalize for Windows
    if cfg!(windows) {
        glob_pattern = glob_pattern.replace('\\', "/");
    }
    
    //  display(&format!("=== DEBUG: Checking hive structure in: {}", glob_pattern));
    
    // Check common hive patterns
    let test_patterns = vec![
        format!("{}/**/*.parquet", glob_pattern),
        format!("{}/*/*.parquet", glob_pattern),
        format!("{}/*/*/*.parquet", glob_pattern),
        format!("{}/*.parquet", glob_pattern), // Direct parquet files in directory
    ];
    
    // Return true if any pattern finds files
    for pattern in test_patterns {
        //  display(&format!("=== DEBUG: Testing hive pattern: {}", pattern));
        if let Ok(mut paths) = glob(&pattern) {
            if let Some(first_file) = paths.next() {
                match first_file {
                    Ok(_file_path) => {
                        //  display(&format!("=== DEBUG: Found hive file: {:?}", _file_path));
                        return true;
                    },
                    Err(_e) => {
                        //  display(&format!("=== DEBUG: Error reading file in pattern {}: {:?}", pattern, _e));
                    }
                }
            }
        } else {
            //  display(&format!("=== DEBUG: Pattern failed: {}", pattern));
        }
    }
    
    //  display(&format!("=== DEBUG: No parquet files found in hive structure"));
    false
}

fn is_valid_glob_pattern(glob_path: &str) -> bool {
    // Only check glob patterns (must contain glob characters)
    if !glob_path.contains('*') && !glob_path.contains('?') && !glob_path.contains('[') {
        return false;
    }
    
    // Fix common recursive wildcard pattern errors
    let mut normalized_pattern = if cfg!(windows) {
        glob_path.replace('\\', "/")
    } else {
        glob_path.to_string()
    };
    
    // Fix "**.ext" to "**/*.ext" (recursive wildcards must be their own component)
    if normalized_pattern.contains("**.") {
        normalized_pattern = normalized_pattern.replace("**.", "**/*.");
    }
    
    // Check if glob pattern matches any files
    match glob(&normalized_pattern) {
        Ok(paths) => paths.filter_map(Result::ok).next().is_some(),
        Err(_e) => {
            #[cfg(debug_assertions)]
            println!("Glob error for pattern '{}': {:?}", normalized_pattern, _e);
            false
        }
    }
}


pub fn scan_lazyframe(
    path: &str, 
    safe_relaxed: bool, 
    asterisk_to_variable_name: Option<&str>,
    input_format: InputFormat,
) -> Result<LazyFrame, PolarsError> {
    scan_lazyframe_with_options(
        path,
        safe_relaxed,
        asterisk_to_variable_name,
        input_format,
        false,
        false,
        None,
        false,
        None,
    )
}

/// `keep_values` (SAS/SPSS only): load value-labelled numeric columns as
/// their numeric codes rather than as the label text.
pub fn scan_lazyframe_with_options(
    path: &str,
    safe_relaxed: bool,
    asterisk_to_variable_name: Option<&str>,
    input_format: InputFormat,
    preserve_order: bool,
    keep_values: bool,
    csv_infer_schema_length: Option<usize>,
    csv_try_parse_dates: bool,
    csv_schema: Option<SchemaRef>,
) -> Result<LazyFrame, PolarsError> {
    match input_format {
        InputFormat::Parquet => scan_lazyframe_parquet(path, safe_relaxed, asterisk_to_variable_name),
        InputFormat::Sas => scan_lazyframe_readstat(path, ReadStatFormat::Sas, preserve_order, keep_values),
        InputFormat::Spss => scan_lazyframe_readstat(path, ReadStatFormat::Spss, preserve_order, keep_values),
        InputFormat::Csv => scan_lazyframe_csv(path, csv_infer_schema_length, csv_try_parse_dates, csv_schema),
    }
}

fn scan_lazyframe_parquet(
    path: &str,
    safe_relaxed: bool,
    asterisk_to_variable_name: Option<&str>,
) -> Result<LazyFrame, PolarsError> {
    let path_obj = Path::new(path);
    
    // Check if it's a directory (hive partitioned dataset)
    if path_obj.is_dir() {
        return scan_hive_partitioned(path, safe_relaxed);
    }
    
    // Handle glob patterns with special options
    match (safe_relaxed, asterisk_to_variable_name) {
        (_, Some(var_name)) => scan_with_filename_extraction(path, var_name),
        (true, _) => scan_with_diagonal_relaxed(path),
        _ => {
            // Default behavior - direct scan_parquet on glob (with pattern normalization)
            let mut normalized_pattern = if cfg!(windows) {
                path.replace('\\', "/")
            } else {
                path.to_string()
            };
            
            // Fix "**.ext" to "**/*.ext"
            if normalized_pattern.contains("**.") {
                normalized_pattern = normalized_pattern.replace("**.", "**/*.");
            }
            
            let mut scan_args = ScanArgsParquet::default();
            scan_args.allow_missing_columns = true;
            scan_args.cache = false;
            LazyFrame::scan_parquet(normalized_pattern.as_str().into(), scan_args.clone())
        }
    }

    
}

pub fn readstat_scan_options(preserve_order: bool, keep_values: bool) -> ReadStatScanOptions {
    let mut options = ReadStatScanOptions::default();
    if preserve_order {
        options.preserve_order = Some(true);
    }
    options.value_labels_as_strings = Some(!keep_values);
    options
}

fn scan_lazyframe_readstat(
    path: &str,
    format: ReadStatFormat,
    preserve_order: bool,
    keep_values: bool,
) -> Result<LazyFrame, PolarsError> {
    if Path::new(path).is_dir() {
        return Err(PolarsError::ComputeError(
            "Directory inputs are not supported for this input format".into(),
        ));
    }

    let has_glob = path.contains('*') || path.contains('?') || path.contains('[');
    if has_glob {
        let mut normalized_pattern = if cfg!(windows) {
            path.replace('\\', "/")
        } else {
            path.to_string()
        };

        // Fix "**.ext" to "**/*.ext"
        if normalized_pattern.contains("**.") {
            normalized_pattern = normalized_pattern.replace("**.", "**/*.");
        }

        let paths = glob(&normalized_pattern).map_err(|e| {
            PolarsError::ComputeError(format!("Invalid glob pattern: {}", e).into())
        })?;
        let file_paths: Result<Vec<PathBuf>, _> = paths.collect();
        let mut file_paths = file_paths.map_err(|e| {
            PolarsError::ComputeError(format!("Failed to read glob results: {}", e).into())
        })?;

        if file_paths.is_empty() {
            return Err(PolarsError::ComputeError(
                format!("No files found matching pattern: {}", normalized_pattern).into(),
            ));
        }

        file_paths.sort();
        let mut frames = Vec::with_capacity(file_paths.len());
        for file_path in file_paths {
            let options = readstat_scan_options(preserve_order, keep_values);
            frames.push(readstat_scan(&file_path, Some(options), Some(format))?);
        }

        return concat(
            frames,
            UnionArgs {
                parallel: true,
                rechunk: false,
                to_supertypes: true,
                diagonal: true,
                strict: false,
                from_partitioned_ds: true,
                maintain_order: true,
            },
        );
    }

    readstat_scan(path, Some(readstat_scan_options(preserve_order, keep_values)), Some(format))
}

fn scan_lazyframe_csv(
    path: &str,
    infer_schema_length: Option<usize>,
    try_parse_dates: bool,
    schema: Option<SchemaRef>,
) -> Result<LazyFrame, PolarsError> {
    let normalized_path = if cfg!(windows) {
        path.replace('\\', "/")
    } else {
        path.to_string()
    };

    let reader = LazyCsvReader::new(PlRefPath::new(normalized_path.as_str()))
        .with_has_header(true)
        .with_glob(true)
        .with_cache(false)
        .with_try_parse_dates(try_parse_dates)
        .with_infer_schema_length(infer_schema_length);

    let reader = if let Some(schema_ref) = schema {
        reader.with_dtype_overwrite(Some(schema_ref))
    } else {
        reader
    };

    reader.finish()
}

fn scan_hive_partitioned(dir_path: &str, safe_relaxed: bool) -> Result<LazyFrame, PolarsError> {
    // Detect hive partitioning structure and create appropriate glob
    let mut glob_pattern = String::from(dir_path);

    // Remove trailing slash if present
    if glob_pattern.ends_with('/') {
        glob_pattern.pop();
    }

    // Normalize for Windows
    if cfg!(windows) {
        glob_pattern = glob_pattern.replace('\\', "/");
    }

    // Check for common hive patterns
    let test_patterns = vec![
        format!("{}/**/*.parquet", glob_pattern),
        format!("{}/*/*.parquet", glob_pattern),
        format!("{}/*/*/*.parquet", glob_pattern),
    ];

    // Find the pattern that matches files
    for pattern in test_patterns {
        if let Ok(paths) = glob(&pattern) {
            let files: Vec<_> = paths.filter_map(Result::ok).collect();
            if !files.is_empty() {
                if safe_relaxed {
                    return scan_with_diagonal_relaxed(&pattern);
                }
                let mut scan_args = ScanArgsParquet::default();
                scan_args.allow_missing_columns = true;
                scan_args.cache = false;
                return LazyFrame::scan_parquet(pattern.as_str().into(), scan_args.clone());
            }
        }
    }

    Err(PolarsError::ComputeError(format!("No parquet files found in hive partitioned structure: {}", dir_path).into()))
}

fn scan_with_diagonal_relaxed(glob_path: &str) -> Result<LazyFrame, PolarsError> {
    // Normalize pattern for Windows and fix recursive wildcards
    let mut normalized_pattern = if cfg!(windows) {
        glob_path.replace('\\', "/")
    } else {
        glob_path.to_string()
    };
    
    // Fix "**.ext" to "**/*.ext"
    if normalized_pattern.contains("**.") {
        normalized_pattern = normalized_pattern.replace("**.", "**/*.");
    }
    
    // Get all matching files
    let paths = glob(&normalized_pattern)
        .map_err(|e| PolarsError::ComputeError(format!("Invalid glob pattern: {}", e).into()))?;
        
    let file_paths: Result<Vec<PathBuf>, _> = paths.collect();
    let file_paths = file_paths
        .map_err(|e| PolarsError::ComputeError(format!("Failed to read glob results: {}", e).into()))?;
    
    if file_paths.is_empty() {
        return Err(PolarsError::ComputeError(format!("No files found matching pattern: {}", normalized_pattern).into()));
    }
    
    // Create individual lazy frames for each file
    let mut scan_args = ScanArgsParquet::default();
    scan_args.allow_missing_columns = true;
    scan_args.cache = false;
    let lazy_frames: Result<Vec<LazyFrame>, PolarsError> = file_paths
        .iter()
        .map(|path| {
            LazyFrame::scan_parquet(
                path.to_string_lossy().as_ref().into(), 
                scan_args.clone(),
            )
        })
        .collect();
    
    let lazy_frames = lazy_frames?;
    
    // Concatenate with diagonal relaxed
    concat(
        lazy_frames,
        UnionArgs {
            parallel: true,
            rechunk: false,
            to_supertypes: true,
            diagonal: true,
            strict: false,
            from_partitioned_ds: true,
            maintain_order: true,
        }
    )
}

fn scan_with_filename_extraction(
    glob_path: &str, 
    variable_name: &str
) -> Result<LazyFrame, PolarsError> {
    // Normalize pattern for Windows and fix recursive wildcards
    let mut normalized_pattern = if cfg!(windows) {
        glob_path.replace('\\', "/")
    } else {
        glob_path.to_string()
    };
    
    // Fix "**.ext" to "**/*.ext"
    if normalized_pattern.contains("**.") {
        normalized_pattern = normalized_pattern.replace("**.", "**/*.");
    }
    
    // Parse the normalized glob pattern to find asterisk position
    let asterisk_pos = normalized_pattern.find('*')
        .ok_or_else(|| PolarsError::ComputeError("No asterisk found in glob pattern".into()))?;
    
    // Create regex pattern from normalized glob
    let before_asterisk = &normalized_pattern[..asterisk_pos];
    let after_asterisk = &normalized_pattern[asterisk_pos + 1..];
    
    // Escape regex special characters in the parts before/after asterisk
    let before_escaped = regex::escape(before_asterisk);
    let after_escaped = regex::escape(after_asterisk);
    
    let regex_pattern = format!("{}(.+?){}", before_escaped, after_escaped);
    let re = Regex::new(&regex_pattern)
        .map_err(|e| PolarsError::ComputeError(format!("Invalid regex pattern: {}", e).into()))?;
    
    // Get all matching files using normalized pattern
    let paths = glob(&normalized_pattern)
        .map_err(|e| PolarsError::ComputeError(format!("Invalid glob pattern: {}", e).into()))?;
        
    let file_paths: Result<Vec<PathBuf>, _> = paths.collect();
    let file_paths = file_paths
        .map_err(|e| PolarsError::ComputeError(format!("Failed to read glob results: {}", e).into()))?;
    
    if file_paths.is_empty() {
        return Err(PolarsError::ComputeError(format!("No files found matching pattern: {}", normalized_pattern).into()));
    }
    
    // Create lazy frames with extracted values
    let lazy_frames: Result<Vec<LazyFrame>, PolarsError> = file_paths
        .iter()
        .map(|path| {
            let path_str = path.to_string_lossy();
            // Normalize the path string for regex matching
            let normalized_path_str = if cfg!(windows) {
                path_str.replace('\\', "/")
            } else {
                path_str.to_string()
            };
            
            // Extract value from filename using regex
            let extracted_value = re.captures(&normalized_path_str)
                .and_then(|caps| caps.get(1))
                .map(|m| m.as_str())
                .unwrap_or("unknown");
            
            // Create lazy frame with extracted column
            let mut scan_args = ScanArgsParquet::default();
            scan_args.allow_missing_columns = true;
            scan_args.cache = false;
            LazyFrame::scan_parquet(
                path_str.as_ref().into(), 
                scan_args.clone()
            )
            .map(|lf| {
                //  display(&format!("Matched, {}: {}", variable_name, extracted_value));
                lf.with_columns([
                    smart_lit(extracted_value).alias(variable_name)
                ])
            })
        })
        .collect();
    
    let lazy_frames = lazy_frames?;
    
    // Concatenate all frames
    concat(
        lazy_frames,
        UnionArgs {
            parallel: true,
            rechunk: false,
            to_supertypes: true,
            diagonal: true,
            strict: false,
            from_partitioned_ds: true,
            maintain_order: true,
        }
    )
}


fn smart_lit(value: &str) -> Expr {
    let trimmed = value.trim();
    
    // Try integer
    if let Ok(int_val) = trimmed.parse::<i64>() {
        return lit(int_val);
    }
    
    // Try float
    if let Ok(float_val) = trimmed.parse::<f64>() {
        return lit(float_val);
    }
    
    // Default to string
    lit(value)
}

fn readstat_format_for_input(input_format: InputFormat) -> Option<ReadStatFormat> {
    match input_format {
        InputFormat::Sas => Some(ReadStatFormat::Sas),
        InputFormat::Spss => Some(ReadStatFormat::Spss),
        _ => None,
    }
}

fn readstat_metadata_row_count(path: &str, input_format: InputFormat) -> Option<usize> {
    if Path::new(path).is_dir() || path.contains('*') || path.contains('?') || path.contains('[') {
        return None;
    }

    let format = readstat_format_for_input(input_format)?;
    let metadata_json = readstat_metadata_json(path, Some(format)).ok()?;
    let metadata: Value = serde_json::from_str(&metadata_json).ok()?;
    metadata
        .get("row_count")
        .and_then(Value::as_u64)
        .map(|v| v as usize)
}

#[derive(Default)]
struct SqlIfColumnCollector {
    columns: Vec<String>,
    seen: HashSet<String>,
}

impl SqlIfColumnCollector {
    fn push_column(&mut self, column: &str) {
        let trimmed = column.trim();
        if trimmed.is_empty() {
            return;
        }
        let key = trimmed.to_ascii_lowercase();
        if self.seen.insert(key) {
            self.columns.push(trimmed.to_string());
        }
    }
}

impl Visitor for SqlIfColumnCollector {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<Self::Break> {
        match expr {
            SqlExpr::Identifier(ident) => self.push_column(&ident.value),
            SqlExpr::CompoundIdentifier(parts) => {
                if let Some(last) = parts.last() {
                    self.push_column(&last.value);
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

pub fn extract_sql_if_columns(sql_if: &str) -> Result<Vec<String>, String> {
    let trimmed = sql_if.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }

    let query = format!("SELECT * FROM df WHERE {}", trimmed);
    let dialect = GenericDialect {};
    let statements = Parser::parse_sql(&dialect, &query)
        .map_err(|e| format!("Failed to parse sql_if: {}", e))?;

    let mut collector = SqlIfColumnCollector::default();
    for statement in statements {
        let _ = statement.visit(&mut collector);
    }
    Ok(collector.columns)
}

fn push_unique_column(columns: &mut Vec<String>, seen: &mut HashSet<String>, name: &str) {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return;
    }
    let key = trimmed.to_ascii_lowercase();
    if seen.insert(key) {
        columns.push(trimmed.to_string());
    }
}

fn projected_readstat_columns(
    selected_columns_ordered: &[String],
    sql_filter: Option<&str>,
) -> Option<Vec<String>> {
    if let Some(sql_filter) = sql_filter {
        let filter_columns = extract_sql_if_columns(sql_filter).ok()?;
        let mut projected = Vec::new();
        let mut seen = HashSet::new();

        for col in selected_columns_ordered {
            push_unique_column(&mut projected, &mut seen, col);
        }
        for col in filter_columns {
            push_unique_column(&mut projected, &mut seen, &col);
        }

        if projected.is_empty() {
            None
        } else {
            Some(projected)
        }
    } else if selected_columns_ordered.is_empty() {
        None
    } else {
        Some(selected_columns_ordered.to_vec())
    }
}

pub fn filtered_row_count_readstat_with_sql(
    path: &str,
    input_format: InputFormat,
    sql_if: &str,
    keep_values: bool,
    readstat_info: Option<&ReadstatInfo>,
) -> Option<usize> {
    if Path::new(path).is_dir() || path.contains('*') || path.contains('?') || path.contains('[') {
        return None;
    }

    let readstat_format = readstat_format_for_input(input_format)?;
    let selected_cols = match extract_sql_if_columns(sql_if) {
        Ok(cols) if cols.is_empty() => None,
        Ok(cols) => Some(cols),
        Err(_) => None,
    };

    let scan_opts = readstat_scan_options(true, keep_values);

    let mut iter = readstat_batch_iter(
        path,
        Some(scan_opts),
        Some(readstat_format),
        selected_cols,
        None,
        None,
    )
    .ok()?;

    let mut total_rows = 0usize;
    while let Some(batch_result) = iter.next() {
        let batch = apply_transforms_to_batch(batch_result.ok()?, readstat_info).ok()?;
        let filtered = apply_sql_filter_to_batch(batch, Some(sql_if)).ok()?;
        total_rows = total_rows.saturating_add(filtered.height());
    }

    Some(total_rows)
}

#[cfg(test)]
mod sql_if_projection_tests {
    use super::{extract_sql_if_columns, infer_default_batch_size, projected_readstat_columns};

    #[test]
    fn extracts_columns_from_sql_if_expression() {
        let cols = extract_sql_if_columns("age > 30 AND country = 'US'").unwrap();
        assert_eq!(cols, vec!["age".to_string(), "country".to_string()]);
    }

    #[test]
    fn extracts_last_part_of_compound_identifier() {
        let cols = extract_sql_if_columns("df.age > 30 AND t.country = 'US'").unwrap();
        assert_eq!(cols, vec!["age".to_string(), "country".to_string()]);
    }

    #[test]
    fn projects_selected_and_filter_columns() {
        let selected = vec!["id".to_string(), "name".to_string()];
        let projected = projected_readstat_columns(
            &selected,
            Some("age > 18 AND name = 'a'"),
        )
        .unwrap();
        assert_eq!(
            projected,
            vec!["id".to_string(), "name".to_string(), "age".to_string()]
        );
    }

    #[test]
    fn falls_back_to_full_scan_on_invalid_sql() {
        let selected = vec!["id".to_string()];
        let projected = projected_readstat_columns(&selected, Some("age >"));
        assert!(projected.is_none());
    }

    #[test]
    fn infer_default_batch_size_matches_expected_scale_for_wide_and_narrow_tables() {
        assert_eq!(infer_default_batch_size(10, None, None), 100_000);
        assert_eq!(infer_default_batch_size(500, None, None), 4_000);
    }

    #[test]
    fn infer_default_batch_size_uses_row_information_when_available() {
        assert_eq!(infer_default_batch_size(2, Some(5_000), None), 5_000);
        assert_eq!(infer_default_batch_size(50, None, Some(300)), 1_000);
    }
}

fn apply_sql_filter_to_batch(batch: DataFrame, sql_if: Option<&str>) -> PolarsResult<DataFrame> {
    let Some(sql_if) = sql_if.filter(|s| !s.trim().is_empty()) else {
        return Ok(batch);
    };

    let mut ctx = SQLContext::new();
    ctx.register("df", batch.lazy());
    ctx.execute(&format!("SELECT * FROM df WHERE {}", sql_if))?.collect()
}

fn apply_cast_to_batch(
    batch: DataFrame,
    cast_json: &str,
    user_cast_json: &str,
    cast_strict: bool,
) -> PolarsResult<DataFrame> {
    let mut batch = batch;
    if !user_cast_json.is_empty() {
        batch = apply_user_cast(batch.lazy(), user_cast_json, cast_strict)?.collect()?;
    }
    if !cast_json.is_empty() {
        batch = apply_cast(batch.lazy(), cast_json)?.collect()?;
    }
    Ok(batch)
}

fn read_to_stata_from_readstat_batches(
    path: &str,
    input_format: InputFormat,
    selected_columns_ordered: &Vec<String>,
    all_columns: &Vec<ColumnInfo>,
    n_rows: usize,
    offset: usize,
    sql_if: Option<&str>,
    cast_json: &str,
    user_cast_json: &str,
    cast_strict: bool,
    stata_offset: usize,
    batch_size: Option<usize>,
    preserve_order: bool,
    keep_values: bool,
    readstat_info: Option<&ReadstatInfo>,
) -> Result<i32, Box<dyn Error>> {
    if all_columns.is_empty() {
        set_macro("n_batches", "0", false);
        return Ok(0);
    }

    let readstat_format = match readstat_format_for_input(input_format) {
        Some(fmt) => fmt,
        None => return Ok(198),
    };

    let effective_batch_size = match batch_size.filter(|v| *v > 0) {
        Some(requested) => adaptive_batch_size(requested, all_columns.len(), n_rows),
        None => infer_default_batch_size(
            selected_columns_ordered.len(),
            (n_rows > 0).then_some(n_rows),
            readstat_metadata_row_count(path, input_format),
        ),
    };
    let n_threads = if n_rows < 1_000 { 1 } else { get_thread_count() };
    let thread_pool = if n_threads > 1 {
        Some(get_thread_pool(n_threads))
    } else {
        None
    };

    let mut scan_opts = readstat_scan_options(preserve_order, keep_values);
    scan_opts.threads = Some(n_threads);
    scan_opts.chunk_size = Some(effective_batch_size);

    let sql_filter = sql_if.filter(|s| !s.trim().is_empty());
    let reader_n_rows = if sql_filter.is_some() {
        None
    } else {
        Some(offset.saturating_add(n_rows))
    };

    // Read only columns needed for output and SQL predicates.
    // Fallback to all columns if SQL parsing fails.
    let selected_cols = projected_readstat_columns(selected_columns_ordered, sql_filter);

    let mut iter = match readstat_batch_iter(
        path,
        Some(scan_opts),
        Some(readstat_format),
        selected_cols,
        reader_n_rows,
        Some(effective_batch_size),
    ) {
        Ok(it) => it,
        Err(e) => {
            display(&format!("Error creating readstat batch iterator: {}", e));
            return Ok(198);
        }
    };

    let mut rows_to_skip = offset;
    let mut rows_remaining = n_rows;
    let mut rows_written = 0usize;
    let mut n_batches = 0usize;

    while rows_remaining > 0 {
        let Some(batch_result) = iter.next() else {
            break;
        };

        let mut batch = match batch_result {
            Ok(df) => df,
            Err(e) => {
                display(&format!("Error reading readstat batch: {}", e));
                return Ok(198);
            }
        };

        batch = match apply_transforms_to_batch(batch, readstat_info) {
            Ok(df) => df,
            Err(e) => {
                display(&format!("Error converting SPSS dates: {}", e));
                return Ok(198);
            }
        };

        batch = match apply_cast_to_batch(batch, cast_json, user_cast_json, cast_strict) {
            Ok(df) => df,
            Err(e) => {
                let msg = format!("cast failed: {}", e);
                set_macro("pq_cast_error", &msg, false);
                display(&msg);
                return Ok(198);
            }
        };

        batch = match apply_sql_filter_to_batch(batch, sql_filter) {
            Ok(df) => df,
            Err(e) => {
                display(&format!("Error in SQL if statement: {}", e));
                return Ok(198);
            }
        };

        if rows_to_skip > 0 {
            let skip_now = rows_to_skip.min(batch.height());
            rows_to_skip -= skip_now;
            if skip_now > 0 {
                batch = batch.slice(skip_now as i64, batch.height() - skip_now);
            }
            if batch.height() == 0 {
                continue;
            }
        }

        if batch.height() > rows_remaining {
            batch = batch.slice(0, rows_remaining);
        }
        if batch.height() == 0 {
            continue;
        }

        if let Err(e) = process_batch_with_strategy(
            &batch,
            rows_written,
            all_columns,
            n_threads,
            n_batches,
            stata_offset,
            thread_pool,
        ) {
            display(&format!("Error processing streamed readstat batch: {:?}", e));
            return Ok(198);
        }

        rows_written += batch.height();
        rows_remaining = rows_remaining.saturating_sub(batch.height());
        n_batches += 1;
    }

    set_macro("n_batches", &n_batches.to_string(), false);
    Ok(0)
}

pub fn read_to_stata(
    path: &str,
    variables_as_str: &str,
    n_rows: usize,
    offset: usize,
    sql_if: Option<&str>,
    mapping: &str,
    safe_relaxed: bool,
    asterisk_to_variable_name: Option<&str>,
    sort:&str,
    stata_offset:usize,
    random_share:f64,
    random_seed:u64,
    batch_size: Option<usize>,
    strl_col_names: &str,
    strl_dta_path: &str,
    input_format: InputFormat,
    preserve_order: bool,
    infer_schema_length: usize,
    parse_dates: bool,
    columns_varlist: &str,
    skip_metadata: bool,
    keep_values: bool,
) -> Result<i32, Box<dyn Error>> {
    // Clear any stale cast error from a previous call
    set_macro("pq_cast_error", "", false);

    // SAS/SPSS header: labels for pq.ado to apply, and SPSS period-date
    // columns to convert (needed even with nostatametadata - it fixes values).
    let readstat_info = readstat_info(path, input_format, keep_values);

    if skip_metadata {
        crate::stata_metadata::clear_metadata_macro();
    } else if !matches!(input_format, InputFormat::Parquet) {
        match &readstat_info {
            Some(info) => crate::stata_metadata::push_metadata_to_macros(&info.envelope),
            None => crate::stata_metadata::clear_metadata_macro(),
        }
    } else {
        match crate::stata_metadata::read_metadata_validated(path) {
            Ok(Some(envelope)) => crate::stata_metadata::push_metadata_to_macros(&envelope),
            Ok(None) => crate::stata_metadata::clear_metadata_macro(),
            Err(e) => {
                display(&format!("Error reading embedded Stata metadata: {e}"));
                return Ok(198);
            }
        }
    }

    let prof = profile_timing_enabled();
    let t_total = Instant::now();
    let mut t_scan = Duration::ZERO;
    let mut t_apply_cast = Duration::ZERO;
    let mut t_cast_cat = Duration::ZERO;
    let mut t_sql = Duration::ZERO;
    let mut t_sample = Duration::ZERO;
    let mut t_sort = Duration::ZERO;
    let mut t_sink_build = Duration::ZERO;
    let mut t_collect_exec = Duration::ZERO;

    // Get column info either from mapping or macros
    let all_columns_unfiltered: Vec<ColumnInfo> = if mapping.is_empty() || mapping == "from_macros" {
        let n_vars_str = get_macro("n_matched_vars", false, None);
        let n_vars = match n_vars_str.parse::<usize>() {
            Ok(num) => num,
            Err(e) => {
                eprintln!("Failed to parse n_vars '{}' as usize: {}", n_vars_str, e);
                0
            }
        };
        column_info_from_macros(n_vars)
    } else {
        serde_json::from_str(mapping).unwrap()
    };


    let selected_columns_ordered: Vec<String> = if variables_as_str.is_empty() || variables_as_str == "from_macro" {
        matched_vars_from_macros()
    } else {
        variables_as_str
            .split_whitespace()
            .map(|s| s.to_string())
            .collect()
    };

    // First, create a HashSet of selected column names for efficient lookups.
    let selected_column_names: HashSet<&str> =
        selected_columns_ordered.iter().map(|s| s.as_str()).collect();

    // Then filter all_columns to only keep columns whose names are in the HashSet
    let all_columns: Vec<ColumnInfo> = all_columns_unfiltered
        .into_iter()
        .filter(|col_info| selected_column_names.contains(col_info.name.as_str()))
        .collect();

    //  display(&format!("Column information: {:?}", all_columns));

    let cast_json = get_macro("cast_json", false, None);
    let user_cast_json = get_macro("pq_user_cast_json", false, None);
    let cast_strict = get_macro("pq_cast_strict", false, None) != "0";

    let has_strl = !strl_col_names.is_empty() && !strl_dta_path.is_empty();
    let has_glob = path.contains('*') || path.contains('?') || path.contains('[');
    let csv_infer_schema_length = if matches!(input_format, InputFormat::Csv) {
        if infer_schema_length == 0 {
            None
        } else {
            Some(infer_schema_length)
        }
    } else {
        None
    };
    let csv_try_parse_dates = matches!(input_format, InputFormat::Csv) && parse_dates;

    // Check fast cache before any disk I/O.
    let requested_cols_for_cache = if columns_varlist.trim().is_empty() {
        let mut cols = selected_columns_ordered.clone();
        cols.sort();
        cols
    } else {
        parse_varlist(columns_varlist)
    };
    let cache_key = FastCacheKey {
        path: path.to_string(),
        sql_if: sql_if.filter(|s| !s.trim().is_empty()).unwrap_or("").to_string(),
        columns: requested_cols_for_cache,
        format: input_format.as_str().to_string(),
        parse_dates,
        infer_schema_length,
        preserve_order,
        keep_values,
    };
    let cached_lf: Option<LazyFrame> = fast_cache::take(&cache_key).map(|df: DataFrame| df.lazy());
    let loaded_from_cache = cached_lf.is_some();

    let csv_schema = if matches!(input_format, InputFormat::Csv) {
        csv_schema_from_describe_macros()
    } else {
        None
    };
    let can_use_readstat_batch_iter = cached_lf.is_none()
        && matches!(input_format, InputFormat::Sas | InputFormat::Spss)
        && !has_strl
        && !has_glob
        && sort.is_empty()
        && random_share <= 0.0;
    if can_use_readstat_batch_iter {
        return read_to_stata_from_readstat_batches(
            path,
            input_format,
            &selected_columns_ordered,
            &all_columns,
            n_rows,
            offset,
            sql_if,
            &cast_json,
            &user_cast_json,
            cast_strict,
            stata_offset,
            batch_size,
            preserve_order,
            keep_values,
            readstat_info.as_ref(),
        );
    }

    // Use cached LazyFrame if available, otherwise scan from disk.
    let t0 = Instant::now();
    let mut df = if let Some(lf) = cached_lf {
        lf
    } else {
        let scanned = match scan_lazyframe_with_options(
            path,
            safe_relaxed,
            asterisk_to_variable_name,
            input_format,
            preserve_order,
            keep_values,
            csv_infer_schema_length,
            csv_try_parse_dates,
            csv_schema,
        ) {
            Ok(df) => df,
            Err(e) => {
                display(&format!("Error scanning lazyframe: {:?}", e));
                return Ok(198);
            },
        };
        match apply_transforms(scanned, readstat_info.as_ref()) {
            Ok(df) => df,
            Err(e) => {
                display(&format!("Error converting SPSS dates: {:?}", e));
                return Ok(198);
            }
        }
    }; // end cached_lf else branch
    if prof {
        t_scan += t0.elapsed();
    }

    // Apply user-specified cast (binary_to_string / cast() option) before compress cast and SQL filter
    if !user_cast_json.is_empty() {
        let t0 = Instant::now();
        df = match apply_user_cast(df, &user_cast_json, cast_strict) {
            Ok(lf) => lf,
            Err(e) => {
                let msg = format!("cast failed: {}", e);
                display(&msg);
                set_macro("pq_cast_error", &msg, false);
                return Ok(198);
            }
        };
        if prof {
            t_apply_cast += t0.elapsed();
        }
    }

    //  display(&format!("Cast: {}", cast_json));
    if !cast_json.is_empty() {
        let t0 = Instant::now();
        df = match apply_cast(
            df,
            &cast_json,
        ) {
            Ok(lf_cast) => lf_cast,
            Err(e) => {
                display(&format!("Cast failed with error: {}", e));
                return Ok(198);
            }
        };
        if prof {
            t_apply_cast += t0.elapsed();
        }
    }

    //  display(&format!("df: {:?}", df.explain(true)));
    // Cast categorical columns to string
    let t0 = Instant::now();
    df = cast_catenum_to_string(&df).unwrap();
    if prof {
        t_cast_cat += t0.elapsed();
    }

    let sql_filter = sql_if.filter(|s| !s.trim().is_empty());

    // For SAS/SPSS, project to requested columns + SQL predicate columns.
    // This enables projection pushdown on non-streaming paths too.
    if !loaded_from_cache && matches!(input_format, InputFormat::Sas | InputFormat::Spss) {
        if let Some(projected_columns) = projected_readstat_columns(&selected_columns_ordered, sql_filter) {
            let projection_exprs: Vec<Expr> = projected_columns
                .iter()
                .map(|name| col(name.as_str()))
                .collect();
            df = df.select(projection_exprs);
        }
    }

    // Apply SQL filter if provided
    if !loaded_from_cache {
    if let Some(sql) = sql_filter {
        let t0 = Instant::now();
        let mut ctx = SQLContext::new();
        ctx.register("df", df);
        
        df = match ctx.execute(&format!("select * from df where {}", sql)) {
            Ok(lazyframe) => lazyframe,
            Err(e) => {
                display(&format!("Error in SQL if statement: {}", e));
                return Ok(198);
            }
        };
        if prof {
            t_sql += t0.elapsed();
        }
    }
    }

    // SAS/SPSS scans are polars AnonymousScans, which the streaming engine used
    // below (sink_batches, sorted_window, collect_sampled_rows) cannot run
    // ("not yet implemented: AnonymousScan"). Collect the projected, filtered
    // frame with the in-memory engine first. Only reached for sort(), random
    // samples, strL columns or globs: plain reads use the readstat batch
    // iterator above.
    if !loaded_from_cache && matches!(input_format, InputFormat::Sas | InputFormat::Spss) {
        df = match df.collect() {
            Ok(materialized) => materialized.lazy(),
            Err(e) => {
                let msg = format!("{:?}", e);
                set_macro("pq_cast_error", &msg, false);
                display(&format!("Error reading {} data: {}", input_format.as_str(), msg));
                return Ok(198);
            }
        };
    }

    // Random sample: stream positions (within the filtered rows) to keep, already
    // narrowed to the in() window. Applied in the write callback when possible.
    let sample_share = random_share > 0.0;
    let mut sample_positions: Option<Arc<Vec<u64>>> = None;
    // Rows reaching the write callback (all filtered rows when sampling inline).
    let mut streamed_rows = n_rows;
    if sample_share {
        let t0 = Instant::now();
        // Population size: describe already counted the (filtered) rows; only
        // recount if that macro is unavailable.
        let population = match described_row_count() {
            Some(n) => n,
            None => match df
                .clone()
                .select([len().alias("n_rows")])
                .collect_with_engine(Engine::Streaming)
                .and_then(|r| r.unwrap_single().column("n_rows")?.get(0)?.try_extract::<usize>())
            {
                Ok(n) => n,
                Err(e) => {
                    display(&format!("Error counting rows for random sample: {}", e));
                    return Ok(198);
                }
            },
        };
        // in() keeps sampled rows offset..offset + n_rows, so drawing more would only
        // make the kept rows a non-uniform subset of the sample.
        let n_sample = ((random_share * population as f64).round() as usize)
            .min(population)
            .min(offset.saturating_add(n_rows));
        let seed = if random_seed == 0 { random_entropy_seed() } else { random_seed };

        // Positions are drawn up front so the sample depends only on the seed, not on
        // batch boundaries or thread count. (A lazy row-index filter would do the same,
        // but polars' streaming engine buffers nearly the whole input for a row index
        // that can't be pushed into the scan.)
        let mut positions = sample_row_indices(population, n_sample, seed);
        positions.truncate(offset.saturating_add(n_rows));
        positions.drain(..offset.min(positions.len()));
        let positions = Arc::new(positions);

        if sort.is_empty() && !has_strl {
            sample_positions = Some(positions);
            streamed_rows = population;
        } else {
            // sort() and strL output need the whole sample before writing.
            df = match collect_sampled_rows(df, &positions) {
                Ok(sampled) => sampled.lazy(),
                Err(e) => {
                    display(&format!("Error drawing random sample: {}", e));
                    return Ok(198);
                }
            };
        }
        if prof {
            t_sample += t0.elapsed();
        }
    }
    let t0 = Instant::now();
    // Whether the in() window has already been applied (by sampling or below).
    let mut window_applied = sample_share;
    if !sort.is_empty() {
        let mut sort_options = SortMultipleOptions::default();
        let mut sort_cols: Vec<PlSmallStr> = Vec::new();
        let mut descending: Vec<bool> = Vec::new();

        for token in sort.split_whitespace() {
            if token.starts_with('-') && token.len() > 1 {
                // Remove the '-' prefix and mark as descending
                sort_cols.push(PlSmallStr::from(&token[1..]));
                descending.push(true);
            } else {
                // Use as-is and mark as ascending
                sort_cols.push(PlSmallStr::from(token));
                descending.push(false);
            }
        }
        sort_options.descending = descending;
        // Stable: ties keep file order, so the output order is fully determined.
        sort_options.maintain_order = true;

        let covers_all_rows = offset == 0
            && described_row_count().is_some_and(|total| n_rows >= total);
        if window_applied || covers_all_rows {
            // No slice after the sort: polars' streaming sort + slice runs as a
            // top-k sized by the slice length (see sorted_window).
            df = df.sort(sort_cols, sort_options);
            window_applied = true;
        } else {
            // Stream only the output columns and sort keys into the top-k buffer.
            let mut keep_cols: Vec<PlSmallStr> = Vec::new();
            let output_cols = selected_columns_ordered.iter().map(|s| PlSmallStr::from(s.as_str()));
            for name in output_cols.chain(sort_cols.iter().cloned()) {
                if !keep_cols.contains(&name) {
                    keep_cols.push(name);
                }
            }
            let projected = df.select(keep_cols.into_iter().map(col).collect::<Vec<_>>());
            df = match sorted_window(projected, &sort_cols, &sort_options, offset, n_rows) {
                Ok(sorted) => sorted.lazy(),
                Err(e) => {
                    display(&format!("Error sorting: {}", e));
                    return Ok(198);
                }
            };
            window_applied = true;
        }
    }
    if prof {
        t_sort += t0.elapsed();
    }

    // Create column expressions from the provided variable list (preserving user-specified order)
    let columns: Vec<Expr> = selected_columns_ordered
        .iter()
        .map(|s| col(s.as_str()))
        .collect();

    //  display(&format!("columns: {:?}", columns));
    let effective_batch_size = if let Some(requested) = batch_size.filter(|v| *v > 0) {
        Some(adaptive_batch_size(requested, columns.len(), streamed_rows))
    } else if matches!(input_format, InputFormat::Sas | InputFormat::Spss) {
        Some(infer_default_batch_size(
            columns.len(),
            (streamed_rows > 0).then_some(streamed_rows),
            readstat_metadata_row_count(path, input_format),
        ))
    } else {
        None
    };
    
    // Determine thread count based on data size
    let n_threads = if n_rows < 1_000 {
        1
    } else {
        get_thread_count()
    };
    
    let thread_pool = if n_threads > 1 {
        Some(get_thread_pool(n_threads))
    } else {
        None
    };
    let row_window: Option<(i64, u32)> = if window_applied {
        None
    } else {
        Some((offset as i64, n_rows as u32))
    };
    let apply_window = |lf: LazyFrame, window: Option<(i64, u32)>| match window {
        Some((off, len)) => lf.slice(off, len),
        None => lf,
    };

    // When strl columns are present, collect the full frame once so that strl and
    // non-strl see exactly the same rows (including any random sampling already applied).
    // The strl columns are written to a .dta file; non-strl continue via sink_batches.
    let (write_lf, write_window): (LazyFrame, Option<(i64, u32)>) = if has_strl {
        let strl_col_vec: Vec<&str> = strl_col_names.split_whitespace().collect();

        let full_df = match apply_window(df.clone(), row_window).collect()
        {
            Ok(d) => d,
            Err(e) => {
                let msg = format!("{:?}", e);
                set_macro("pq_cast_error", &msg, false);
                display(&format!("Error collecting frame for strl write: {}", msg));
                return Ok(198);
            }
        };

        let strl_only = match full_df.select(strl_col_vec.as_slice()) {
            Ok(d) => d,
            Err(e) => {
                display(&format!("Error selecting strl columns: {:?}", e));
                return Ok(198);
            }
        };

        // Add absolute row-index key (stata_offset+1 .. stata_offset+n_strl) so
        // Stata can do `gen _pq_strl_key = _n` in memory and merge 1:1 without
        // any negative-key tricks.  For pq use (stata_offset=0) keys are 1..N;
        // for pq append (stata_offset=n_obs_already) keys are n_obs_already+1..n_obs_after.
        let n_strl = strl_only.height() as i32;
        let key_start = stata_offset as i32 + 1;
        let key_series = Series::new(
            "_pq_strl_key".into(),
            (key_start..=key_start + n_strl - 1).collect::<Vec<i32>>(),
        );
        let strl_with_key = match strl_only.hstack(&[key_series.into_column()]) {
            Ok(d) => d,
            Err(e) => {
                display(&format!("Error adding key column to strl frame: {:?}", e));
                return Ok(198);
            }
        };

        {
            use polars_readstat_rs::stata::writer::StataWriter;
            let writer = StataWriter::new(strl_dta_path)
                .with_compress(false);
            if let Err(e) = writer.write_df(&strl_with_key) {
                display(&format!("Error writing strl .dta: {:?}", e));
                return Ok(198);
            }
        }
        set_macro("strl_dta_n_rows", &full_df.height().to_string(), false);

        // Non-strl: already sliced
        (full_df.lazy(), None)
    } else {
        (df, row_window)
    };

    let all_columns_ref = Arc::new(all_columns);
    let row_offset = Arc::new(AtomicUsize::new(0));
    let batch_counter = Arc::new(AtomicUsize::new(0));
    let batch_write_nanos = Arc::new(AtomicU64::new(0));

    let all_columns_cb = Arc::clone(&all_columns_ref);
    let row_offset_cb = Arc::clone(&row_offset);
    let batch_counter_cb = Arc::clone(&batch_counter);
    let batch_write_nanos_cb = Arc::clone(&batch_write_nanos);
    let read_pool_cb = thread_pool;
    let chunk_size = effective_batch_size.and_then(NonZeroUsize::new);
    let sampler_cb = sample_positions.map(|p| std::sync::Mutex::new(StreamSampler::new(p)));

    let t0 = Instant::now();
    let sink_lf = match apply_window(write_lf.select(&columns), write_window)
        .sink_batches(
            PlanCallback::new(move |batch: DataFrame| {
                let t_batch = Instant::now();
                let (batch, sample_done) = match &sampler_cb {
                    Some(sampler) => {
                        let mut sampler = sampler.lock().unwrap();
                        let picked = sampler.take(&batch)?;
                        (picked, sampler.is_done())
                    }
                    None => (batch, false),
                };
                if batch.height() == 0 {
                    return Ok(sample_done);
                }
                let start_index = row_offset_cb.fetch_add(batch.height(), Ordering::SeqCst);
                let batchi = batch_counter_cb.fetch_add(1, Ordering::SeqCst);
                process_batch_with_strategy(
                    &batch,
                    start_index,
                    all_columns_cb.as_ref(),
                    n_threads,
                    batchi,
                    stata_offset,
                    read_pool_cb,
                )?;
                batch_write_nanos_cb.fetch_add(t_batch.elapsed().as_nanos() as u64, Ordering::Relaxed);
                // Stop the scan once the last sampled row is written.
                Ok(sample_done)
            }),
            true,
            chunk_size,
        )
    {
        Ok(lf) => lf,
        Err(e) => {
            display(&format!("Error creating streaming batch sink: {:?}", e));
            return Ok(198);
        }
    };
    if prof {
        t_sink_build += t0.elapsed();
    }

    let t0 = Instant::now();
    // collect() would run the in-memory engine: the whole result is materialized
    // before the callback sees the first batch.
    if let Err(e) = sink_lf.collect_with_engine(Engine::Streaming) {
        let msg = format!("{:?}", e);
        set_macro("pq_cast_error", &msg, false);
        display(&format!("Error collecting streamed batches: {}", msg));
        return Ok(198);
    }
    if prof {
        t_collect_exec += t0.elapsed();
    }

    set_macro(
        "n_batches",
        &batch_counter.load(Ordering::SeqCst).to_string(),
        false
    );

    if prof {
        let t_total_elapsed = t_total.elapsed();
        let t_batch_write = Duration::from_nanos(batch_write_nanos.load(Ordering::Relaxed));
        display(&format!(
            "[pq profile read format({})] total={:.2}ms scan={:.2}ms cast={:.2}ms cat_cast={:.2}ms sql={:.2}ms sample={:.2}ms sort={:.2}ms sink_build={:.2}ms collect_exec={:.2}ms batch_write={:.2}ms batches={}",
            input_format.as_str(),
            ms(t_total_elapsed),
            ms(t_scan),
            ms(t_apply_cast),
            ms(t_cast_cat),
            ms(t_sql),
            ms(t_sample),
            ms(t_sort),
            ms(t_sink_build),
            ms(t_collect_exec),
            ms(t_batch_write),
            batch_counter.load(Ordering::Relaxed),
        ));
    }

    //  Release freed heap memory back to the OS on Linux (HPC cgroup memory limits).
    #[cfg(target_os = "linux")]
    unsafe { libc::malloc_trim(0); }

    Ok(0)
}


/// SplitMix64: tiny, well-specified PRNG. Implemented here (rather than via `rand`)
/// so a given random_seed selects the same rows across pq and dependency versions.
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform integer in [0, bound), bound > 0 (Lemire's multiply-shift with rejection).
    fn below(&mut self, bound: u64) -> u64 {
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let m = (self.next_u64() as u128) * (bound as u128);
            if (m as u64) >= threshold {
                return (m >> 64) as u64;
            }
        }
    }
}

/// Rows describe counted (after the if() filter), from its n_rows macro.
fn described_row_count() -> Option<usize> {
    get_macro("n_rows", false, None).trim().parse::<usize>().ok()
}

/// The first `k` rows of a sort, kept from batches as they stream in. The buffer
/// is sorted and cut back to `k` rows whenever it passes `compact_at`, so memory
/// stays near `compact_at` rows however long the input is.
struct TopKBuffer {
    buffer: DataFrame,
    by: Vec<PlSmallStr>,
    options: SortMultipleOptions,
    k: usize,
    compact_at: usize,
}

impl TopKBuffer {
    fn new(schema: &Schema, by: &[PlSmallStr], options: &SortMultipleOptions, k: usize, compact_at: usize) -> Self {
        Self {
            buffer: DataFrame::empty_with_schema(schema),
            by: by.to_vec(),
            options: options.clone(),
            k,
            compact_at: compact_at.max(k),
        }
    }

    fn push(&mut self, batch: DataFrame) -> PolarsResult<()> {
        self.buffer.vstack_mut_owned(batch)?;
        if self.buffer.height() > self.compact_at {
            self.buffer = self.sorted_slice(0, self.k)?;
        }
        Ok(())
    }

    /// Sorted rows offset..offset + n_rows (offset + n_rows <= k).
    fn finish(self, offset: usize, n_rows: usize) -> PolarsResult<DataFrame> {
        self.sorted_slice(offset, n_rows)
    }

    /// Sorts only the key columns plus a row index, then gathers the kept rows.
    /// DataFrame::sort would first copy the whole multi-chunk buffer into one
    /// chunk. Stable sort with earlier rows first in the buffer, so ties keep
    /// stream order across compactions.
    fn sorted_slice(&self, offset: usize, len: usize) -> PolarsResult<DataFrame> {
        let index_name = PlSmallStr::from_static("__pq_topk_row");
        let keys = self
            .buffer
            .select(self.by.clone())?
            .with_row_index(index_name.clone(), None)?;
        let by_columns = self
            .by
            .iter()
            .map(|name| keys.column(name).cloned())
            .collect::<PolarsResult<Vec<Column>>>()?;
        let top = keys.sort_impl(by_columns, self.options.clone(), Some((0, offset.saturating_add(len))))?;
        let rows = top.column(&index_name)?.idx()?.slice(offset as i64, len);
        self.buffer.take(&rows)
    }
}

/// Rows offset..offset + n_rows of `lf` sorted by `by`, in bounded memory.
/// Polars' own sort + slice on the streaming engine runs as a top-k that reserves
/// memory for the whole slice length up front (slice(0, u32::MAX) tried to
/// allocate 103 GB; a 15M-row window peaked at 6.9 GB in polars 0.55).
fn sorted_window(
    lf: LazyFrame,
    by: &[PlSmallStr],
    options: &SortMultipleOptions,
    offset: usize,
    n_rows: usize,
) -> PolarsResult<DataFrame> {
    let k = offset.saturating_add(n_rows);
    let mut lf = lf;
    let schema = lf.collect_schema()?;
    let top = Arc::new(std::sync::Mutex::new(TopKBuffer::new(
        &schema,
        by,
        options,
        k,
        k.saturating_mul(2).max(1 << 16),
    )));
    let top_cb = Arc::clone(&top);
    lf.sink_batches(
        PlanCallback::new(move |batch: DataFrame| {
            top_cb.lock().unwrap().push(batch)?;
            Ok(false)
        }),
        true,
        None,
    )?
    .collect_with_engine(Engine::Streaming)?;

    let top = Arc::try_unwrap(top)
        .map_err(|_| PolarsError::ComputeError("sort buffer still in use".into()))?
        .into_inner()
        .unwrap();
    top.finish(offset, n_rows)
}

/// Picks rows at sorted stream positions out of batches that arrive in order.
struct StreamSampler {
    positions: Arc<Vec<u64>>,
    next: usize,
    rows_seen: u64,
}

impl StreamSampler {
    fn new(positions: Arc<Vec<u64>>) -> Self {
        Self { positions, next: 0, rows_seen: 0 }
    }

    fn take(&mut self, batch: &DataFrame) -> PolarsResult<DataFrame> {
        let end = self.rows_seen + batch.height() as u64;
        let mut local: Vec<IdxSize> = Vec::new();
        while self.next < self.positions.len() && self.positions[self.next] < end {
            local.push((self.positions[self.next] - self.rows_seen) as IdxSize);
            self.next += 1;
        }
        self.rows_seen = end;
        batch.take(&IdxCa::from_vec("".into(), local))
    }

    fn is_done(&self) -> bool {
        self.next >= self.positions.len()
    }
}

/// Stream `lf`, keeping only the rows at `positions`. Memory is the sample plus
/// the batches in flight.
fn collect_sampled_rows(lf: LazyFrame, positions: &Arc<Vec<u64>>) -> PolarsResult<DataFrame> {
    let mut lf = lf;
    let schema = lf.collect_schema()?;
    let sampler = std::sync::Mutex::new(StreamSampler::new(Arc::clone(positions)));
    let parts: Arc<std::sync::Mutex<Vec<DataFrame>>> = Arc::default();
    let parts_cb = Arc::clone(&parts);
    lf.sink_batches(
        PlanCallback::new(move |batch: DataFrame| {
            let mut sampler = sampler.lock().unwrap();
            let picked = sampler.take(&batch)?;
            if picked.height() > 0 {
                parts_cb.lock().unwrap().push(picked);
            }
            Ok(sampler.is_done())
        }),
        true,
        None,
    )?
    .collect_with_engine(Engine::Streaming)?;

    let parts = std::mem::take(&mut *parts.lock().unwrap());
    if parts.is_empty() {
        return Ok(DataFrame::empty_with_schema(&schema));
    }
    let mut parts = parts.into_iter();
    let mut out = parts.next().unwrap();
    for part in parts {
        out.vstack_mut_owned(part)?;
    }
    Ok(out)
}

fn random_entropy_seed() -> u64 {
    use std::hash::{BuildHasher, Hasher};
    std::collections::hash_map::RandomState::new().build_hasher().finish()
}

/// Exactly `k` distinct row positions drawn uniformly from 0..n (without
/// replacement), returned sorted. Floyd's algorithm: O(k) time and memory.
fn sample_row_indices(n: usize, k: usize, seed: u64) -> Vec<u64> {
    let k = k.min(n);
    let mut rng = SplitMix64(seed);
    let mut chosen: HashSet<u64> = HashSet::with_capacity(k);
    for j in (n - k) as u64..n as u64 {
        let t = rng.below(j + 1);
        if !chosen.insert(t) {
            chosen.insert(j);
        }
    }
    let mut out: Vec<u64> = chosen.into_iter().collect();
    out.sort_unstable();
    out
}

#[cfg(test)]
mod sample_tests {
    use super::{sample_row_indices, TopKBuffer};
    use polars::prelude::*;

    #[test]
    fn topk_buffer_matches_full_sort_across_compactions() {
        // Values with many ties; `pos` records stream order to check stability.
        let n = 5_000i32;
        let full = df!(
            "v" => (0..n).map(|i| (i * 7919) % 97).collect::<Vec<i32>>(),
            "pos" => (0..n).collect::<Vec<i32>>()
        )
        .unwrap();
        let opts = SortMultipleOptions::default()
            .with_order_descending(true)
            .with_maintain_order(true);
        let by = vec![PlSmallStr::from("v")];
        let expected = full.sort(by.clone(), opts.clone()).unwrap().slice(40, 60);

        // k = 100 with compaction at 150 rows: compacts many times over 50 batches.
        let mut top = TopKBuffer::new(full.schema(), &by, &opts, 100, 150);
        for start in (0..n as i64).step_by(100) {
            top.push(full.slice(start, 100)).unwrap();
        }
        let got = top.finish(40, 60).unwrap();
        assert!(got.equals(&expected), "{got}\n{expected}");
    }

    #[test]
    fn draws_exactly_k_distinct_in_range() {
        for &(n, k) in &[(0usize, 0usize), (10, 0), (10, 10), (1001, 100), (1001, 500), (5, 3)] {
            let idx = sample_row_indices(n, k, 12345);
            assert_eq!(idx.len(), k);
            assert!(idx.windows(2).all(|w| w[0] < w[1]));
            assert!(idx.iter().all(|&i| (i as usize) < n));
        }
    }

    #[test]
    fn same_seed_same_rows_different_seed_different_rows() {
        assert_eq!(sample_row_indices(100_000, 1_000, 7), sample_row_indices(100_000, 1_000, 7));
        assert_ne!(sample_row_indices(100_000, 1_000, 7), sample_row_indices(100_000, 1_000, 8));
    }

    #[test]
    fn roughly_uniform_over_positions() {
        // Each of 10 deciles should get ~10% of 100 * 1000 draws.
        let mut counts = [0usize; 10];
        for seed in 0..100u64 {
            for i in sample_row_indices(10_000, 1_000, seed) {
                counts[(i / 1_000) as usize] += 1;
            }
        }
        assert!(counts.iter().all(|&c| (9_000..11_000).contains(&c)), "{:?}", counts);
    }
}

// To cast all categorical columns to string:
pub fn cast_catenum_to_string(lf: &LazyFrame) -> Result<LazyFrame, PolarsError> {
    // Collect the schema from the LazyFrame
    let mut lf_internal = lf.to_owned();
    let schema = lf_internal.collect_schema()?;
    
    // Identify categorical columns from the schema
    let cat_expressions: Vec<Expr> = schema.iter()
        .filter_map(|(name, dtype)| {
            if matches!(dtype, DataType::Categorical(_, _) | DataType::Enum(_, _)) {
                Some(col(name.clone()).cast(DataType::String))
            } else {
                None
            }
        })
        .collect();
    
    // If there are categorical columns, apply the transformations
    if !cat_expressions.is_empty() {
        Ok(lf_internal.with_columns(cat_expressions))
    } else {
        // If no categorical columns found, return the original LazyFrame
        Ok(lf_internal)
    }
}


// Create column info from Stata macros
fn column_info_from_macros(n_vars: usize) -> Vec<ColumnInfo> {
    let mut column_infos = Vec::with_capacity(n_vars);
    
    for i in 0..n_vars {
        let index_macro = get_macro(&format!("v_to_read_index_{}", i + 1), false, None);
        let index = index_macro
            .trim()
            .parse::<usize>()
            .ok()
            .and_then(|v| v.checked_sub(1))
            .unwrap_or(i);
        let name = get_macro(&format!("v_to_read_name_{}", i+1), false, None);
        let dtype = get_macro(&format!("v_to_read_p_type_{}", i+1), false, None);
        let stata_type = get_macro(&format!("v_to_read_type_{}", i+1), false, None);
        
        column_infos.push(ColumnInfo {
            index,
            name,
            dtype,
            stata_type,
        });
    }
    
    //  display(&format!("{:?}", column_infos));
            
    column_infos
}

fn process_batch_with_strategy(
    batch: &DataFrame,
    start_index: usize,
    all_columns: &Vec<ColumnInfo>,
    n_threads: usize,
    _n_batch:usize,
    stata_offset:usize,
    thread_pool: Option<&rayon::ThreadPool>,
) -> PolarsResult<()> {
    let row_count = batch.height();
    if n_threads <= 1 || row_count < 10_000 {
        return process_batch_single_thread(batch, start_index, all_columns, stata_offset);
    }

    let (_special_columns,
         regular_columns): (Vec<_>, Vec<_>) = all_columns.iter().enumerate()
        .partition(|(_, col_info)| {
            col_info.stata_type == "strl" || col_info.stata_type == "binary"
        });

    let run = || -> PolarsResult<()> {
        if !regular_columns.is_empty() {
            let regular_column_infos: Vec<ColumnInfo> = regular_columns.iter()
                .map(|(_, col_info)| (*col_info).clone())
                .collect();
            process_regular_by_row(batch, start_index, &regular_column_infos, stata_offset)?;
        }
        Ok(())
    };

    if let Some(pool) = thread_pool {
        pool.install(run)
    } else {
        run()
    }
}

fn process_regular_by_row(
    batch: &DataFrame,
    start_index: usize,
    columns: &Vec<ColumnInfo>,
    stata_offset: usize,
) -> PolarsResult<()> {
    let row_count = batch.height();
    
    // Calculate chunk size for processing
    let chunk_size = std::cmp::max(100, row_count / (rayon::current_num_threads() * 4));
    
    // Create chunks of row ranges and process them in parallel
    (0..row_count).into_par_iter()
        .chunks(chunk_size)
        .try_for_each(|chunk| {
            // Get the start and end row for this chunk
            let start_row = chunk[0];
            let end_row = chunk[chunk.len() - 1] + 1;
            
            // Process this range of rows for regular columns
            process_row_range(batch, start_index, start_row, end_row, columns, stata_offset)
        })
}

// Single-threaded implementation (fallback)
fn process_batch_single_thread(
    batch: &DataFrame,
    start_index: usize,
    all_columns: &Vec<ColumnInfo>,
    stata_offset: usize,
) -> PolarsResult<()> {
    // Process all rows for all columns in a single thread
    set_macro("n_batches", "1", false);

    let (_special_columns, regular_columns): (Vec<_>, Vec<_>) = all_columns.iter().enumerate()
        .partition(|(_, col_info)| {
            col_info.stata_type == "strl" || col_info.stata_type == "binary"
        });

    let regular_column_infos: Vec<ColumnInfo> = regular_columns.iter()
                .map(|(_, col_info)| (*col_info).clone())
                .collect();
    let regular_process_out = process_row_range(batch, start_index, 0, batch.height(), &regular_column_infos, stata_offset);



    // strL columns are written to .dta inside read_to_stata, skip them here

    regular_process_out
}

// Process a specific range of rows for all columns
fn process_row_range(
    batch: &DataFrame,
    start_index: usize,
    start_row: usize,
    end_row: usize,
    all_columns: &Vec<ColumnInfo>,
    stata_offset: usize,
) -> PolarsResult<()> {
    // Iterate through each column
    for (_col_idx, col_info) in all_columns.iter().enumerate() {
        // Get the column by name
        let col = batch.column(&col_info.name)?;
        
        // Process each value in the column based on its Stata type
        match col_info.stata_type.as_str() {
            "strl" => {
                //  Do nothing, handled elsewhwere
                // let message= format!("Strl assignment not implemented yet: {}",col.name());
                // return Err(PolarsError::SchemaMismatch(
                //     ErrString::from(message)
                // ));                
            },
            "binary" => {
                let message= format!("Binary assignment not implemented yet: {}",col.name());
                return Err(PolarsError::SchemaMismatch(
                    ErrString::from(message)
                ));                
            },
            "string" => {
                // Handle string types
                if let Ok(str_col) = col.str() {
                    for row_idx in start_row..end_row {
                        let global_row_idx = row_idx + start_index;

                        // Get the string value at this row position
                        let opt_val = match str_col.get(row_idx) {
                            Some(s) => Some(s.to_string()),
                            None => None
                        };
                        
                        replace_string(
                            opt_val, 
                            global_row_idx + 1 + stata_offset, // +1 because replace_string expects 1-indexed
                            col_info.index + 1        // +1 because replace functions expect 1-indexed
                        );
                    }
                }
            },
            "datetime" => {
                // Process datetime with appropriate time unit
                process_datetime_column(col, start_row, end_row, start_index, col_info.index + 1, stata_offset)?;
            },
            _ => {
                // Handle numeric types (including date/time which get converted to numeric)
                process_numeric_column(col, col_info, start_row, end_row, start_index, col_info.index + 1, stata_offset)?;
            }
        }
    }
    
    Ok(())
}

// Helper function to process datetime columns
fn process_datetime_column(
    col: &Column,
    start_row: usize,
    end_row: usize,
    start_index: usize,
    col_idx: usize,
    stata_offset: usize
) -> PolarsResult<()> {
    // Get the time_unit from the schema if it's a datetime column
    let time_unit = if col.dtype().is_temporal() {
        match col.dtype() {
            DataType::Datetime(time_unit, _) => Some(*time_unit),
            _ => None
        }
    } else {
        None
    };

    if time_unit.is_none() {
        return Err(PolarsError::SchemaMismatch(
            ErrString::from(format!("No time unit specified for column {}", col.name()))
        ));
    }
    
    let time_unit_unwrapped = time_unit.unwrap();
    
    let mills_factor = match time_unit_unwrapped {
        TimeUnit::Nanoseconds => (SEC_NANOSECOND/SEC_MILLISECOND) as f64,
        TimeUnit::Microseconds => (SEC_MICROSECOND/SEC_MILLISECOND) as f64,
        TimeUnit::Milliseconds => 1.0,
    };
    
    let sec_shift_scaled = (SEC_SHIFT_SAS_STATA as f64) * (SEC_MILLISECOND as f64);

    // Fast path: typed DatetimeChunked access avoids AnyValue boxing per row.
    // DatetimeChunked is Logical<DatetimeType, Int64Type>; .phys gives the underlying Int64Chunked.
    if let Ok(ca) = col.datetime() {
        for row_idx in start_row..end_row {
            let global_row_idx = row_idx + start_index;
            let value = ca.phys.get(row_idx).map(|v| v as f64 / mills_factor + sec_shift_scaled);
            replace_number(value, global_row_idx + 1 + stata_offset, col_idx);
        }
        return Ok(());
    }

    // Fallback: AnyValue path
    for row_idx in start_row..end_row {
        let global_row_idx = row_idx + start_index;
        let value: Option<f64> = match col.get(row_idx) {
            Ok(AnyValue::Datetime(v, _, _)) => {
                Some(v as f64 / mills_factor + sec_shift_scaled)
            },
            _ => None
        };
        replace_number(
            value,
            global_row_idx + 1 + stata_offset,
            col_idx
        );
    }

    Ok(())
}

// Helper function to process numeric columns with appropriate type conversion
fn process_numeric_column(
    col: &Column,
    col_info: &ColumnInfo,
    start_row: usize,
    end_row: usize,
    start_index: usize,
    col_idx: usize,
    stata_offset: usize,
) -> PolarsResult<()> {
    let write_number = |row_idx: usize, value: Option<f64>| {
        let global_row_idx = row_idx + start_index;
        replace_number(value, global_row_idx + 1 + stata_offset, col_idx);
    };

    // Fast typed path avoids AnyValue matching for common numeric primitives.
    match col_info.dtype.as_str() {
        "Boolean" => {
            if let Ok(ca) = col.bool() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| if v { 1.0 } else { 0.0 }));
                }
                return Ok(());
            }
        }
        "Int8" => {
            if let Ok(ca) = col.i8() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "Int16" => {
            if let Ok(ca) = col.i16() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "Int32" => {
            if let Ok(ca) = col.i32() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "Int64" => {
            if let Ok(ca) = col.i64() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "UInt8" => {
            if let Ok(ca) = col.u8() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "UInt16" => {
            if let Ok(ca) = col.u16() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "UInt32" => {
            if let Ok(ca) = col.u32() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "UInt64" => {
            if let Ok(ca) = col.u64() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "Float32" => {
            if let Ok(ca) = col.f32() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx).map(|v| v as f64));
                }
                return Ok(());
            }
        }
        "Float64" => {
            if let Ok(ca) = col.f64() {
                for row_idx in start_row..end_row {
                    write_number(row_idx, ca.get(row_idx));
                }
                return Ok(());
            }
        }
        _ => {}
    }

    // Use function pointers for better performance
    let converter: fn(&AnyValue) -> Option<f64> = match col_info.dtype.as_str() {
        "Boolean" => |av| match av { AnyValue::Boolean(b) => Some(if *b { 1.0 } else { 0.0 }), _ => None },
        "Int8" => |av| match av { AnyValue::Int8(v) => Some(*v as f64), _ => None },
        "Int16" => |av| match av { AnyValue::Int16(v) => Some(*v as f64), _ => None },
        "Int32" => |av| match av { AnyValue::Int32(v) => Some(*v as f64), _ => None },
        "Int64" => |av| match av { AnyValue::Int64(v) => Some(*v as f64), _ => None },
        "UInt8" => |av| match av { AnyValue::UInt8(v) => Some(*v as f64), _ => None },
        "UInt16" => |av| match av { AnyValue::UInt16(v) => Some(*v as f64), _ => None },
        "UInt32" => |av| match av { AnyValue::UInt32(v) => Some(*v as f64), _ => None },
        "UInt64" => |av| match av { AnyValue::UInt64(v) => Some(*v as f64), _ => None },
        "Float32" => |av| match av { AnyValue::Float32(v) => Some(*v as f64), _ => None },
        "Float64" => |av| match av { AnyValue::Float64(v) => Some(*v), _ => None },
        "Date" => |av| match av { AnyValue::Date(v) => Some((*v + DAY_SHIFT_SAS_STATA) as f64), _ => None },
        "Time" => |av| match av { AnyValue::Time(v) => Some((*v / SEC_MICROSECOND) as f64), _ => None },
        _ => return Ok(()) // Skip unknown types
    };

    // Get the column's data type from the stored string representation
    for row_idx in start_row..end_row {
        let value = col.get(row_idx).ok().and_then(|av| converter(&av));
        write_number(row_idx, value);
    }
    Ok(())
}



pub fn write_overflow_batch_to_dta(
    path: &str,
    dta_output_path: &str,
    columns: Option<&str>,
    n_rows: usize,
    offset: usize,
    sql_if: Option<&str>,
    safe_relaxed: bool,
    asterisk_to_variable_name: Option<&str>,
    _random_share: f64,
    _random_seed: u64,
    input_format: InputFormat,
    infer_schema_length: usize,
    parse_dates: bool,
    keep_values: bool,
) -> Result<i32, Box<dyn Error>> {
    use polars_readstat_rs::stata::writer::StataWriter;

    let csv_infer_schema_length = if matches!(input_format, InputFormat::Csv) {
        if infer_schema_length == 0 {
            None
        } else {
            Some(infer_schema_length)
        }
    } else {
        None
    };
    let csv_try_parse_dates = matches!(input_format, InputFormat::Csv) && parse_dates;

    // Use scan_lazyframe to properly handle glob patterns and other edge cases
    let mut df = match scan_lazyframe_with_options(
        path,
        safe_relaxed,
        asterisk_to_variable_name,
        input_format,
        // Rows past the first batch are located by position, so they must
        // come in file order.
        true,
        keep_values,
        csv_infer_schema_length,
        csv_try_parse_dates,
        None,
    )
    .and_then(|lf| apply_transforms(lf, readstat_info(path, input_format, keep_values).as_ref()))
    {
        Ok(lf) => lf,
        Err(e) => {
            display(&format!("write_overflow_dta: error scanning source data: {:?}", e));
            return Ok(198);
        }
    };

    // Select columns if specified
    if let Some(col_names) = columns {
        if !col_names.is_empty() {
            let cols: Vec<&str> = col_names.split_whitespace().collect();
            let col_exprs: Vec<Expr> = cols.iter().map(|s| col(*s)).collect();
            df = df.select(col_exprs);
        }
    }

    // Apply SQL if filter if provided
    if let Some(sql_filter) = sql_if {
        if !sql_filter.is_empty() {
            let mut ctx = SQLContext::new();
            ctx.register("df", df.clone());
            df = match ctx.execute(&format!("SELECT * FROM df WHERE {}", sql_filter)) {
                Ok(lf) => lf,
                Err(e) => {
                    display(&format!("write_overflow_dta: error in SQL filter: {:?}", e));
                    return Ok(198);
                }
            };
        }
    }

    // Apply offset and limit (n_rows)
    if offset > 0 {
        df = df.slice(offset as i64, n_rows as u32);
    } else if n_rows > 0 {
        df = df.limit(n_rows as u32);
    }

    // TODO: Apply random sampling if requested (random_share, random_seed)

    // Collect to DataFrame
    let result_df = df.collect();

    let result_df = match result_df {
        Ok(df) => df,
        Err(e) => {
            display(&format!("write_overflow_dta: error collecting dataframe: {:?}", e));
            return Ok(198);
        }
    };

    let n_rows_written = result_df.height();

    // Write FULL dataframe to .dta via StataWriter with explicit settings
    let writer = StataWriter::new(dta_output_path)
        .with_compress(false);  // Disable compression to match Python behavior

    if let Err(e) = writer.write_df(&result_df) {
        display(&format!("write_overflow_dta: error writing .dta: {:?}", e));
        return Ok(198);
    }

    // Set macro with number of rows written for ado to use
    set_macro("overflow_dta_n_rows", &n_rows_written.to_string(), false);

    Ok(0)
}
