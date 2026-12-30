{smcl}
{* *! version 4.0.7 December 2026}{...}
{title:Title}

{phang}
{bf:pq} {hline 2} Read, write, and manage Parquet, SAS, SPSS, and CSV files in Stata

{marker syntax}{...}
{title:Syntax}

{phang}
Import a file into Stata (format inferred from file extension; override with {opt format()}):

{p 8 17 2}
{cmd:pq use} [{varlist}] {cmd:using} {it:filename} [, {opt clear} {opt append} {opt in(range)} {opt if(expression)} {opt relaxed} {opt asterisk_to_variable(string)} {opt sort(varlist)} {opt preserve_order} {opt keep_values}
{opt compress} {opt compress_string_to_numeric} {opt random_n(integer 0)} {opt batch_size(integer)}
{opt random_share(float 0.0)} {opt random_seed(integer 0)} {opt infer_schema_length(integer 10000)} {opt parse_dates}
{opt format(string)} {opt fast} {opt drop(varlist)} {opt drop_strl} {opt nostatametadata} {opt metadata_only}
{opt cast(json)} {opt lax} {opt safe_int64} {opt binary_to_string}]

{phang}
Format-specific shortcuts for import:

{p 8 17 2}
{cmd:pq use_sas} [{varlist}] {cmd:using} {it:filename} [, {it:use_options}]

{p 8 17 2}
{cmd:pq use_spss} [{varlist}] {cmd:using} {it:filename} [, {it:use_options}]

{p 8 17 2}
{cmd:pq use_csv} [{varlist}] {cmd:using} {it:filename} [, {it:use_options} {opt infer_schema_length(integer 10000)} {opt parse_dates}]

{phang}
Append a file to existing data (format inferred from file extension; override with {opt format()}):

{p 8 17 2}
{cmd:pq append} [{varlist}] {cmd:using} {it:filename} [, {opt in(range)} {opt if(expression)} {opt relaxed} {opt asterisk_to_variable(string)} {opt sort(varlist)} {opt preserve_order} {opt keep_values} {opt compress}
{opt compress_string_to_numeric} {opt random_n(integer 0)} {opt batch_size(integer)}
{opt random_share(float 0.0)} {opt random_seed(integer 0)} {opt infer_schema_length(integer 10000)} {opt parse_dates}
{opt format(string)} {opt drop(varlist)} {opt drop_strl} {opt nostatametadata}
{opt cast(json)} {opt lax} {opt safe_int64} {opt binary_to_string}]

{phang}
Merge a file with existing data (format inferred from file extension; override with {opt format()}):

{p 8 17 2}
{cmd:pq merge} {it:merge_type} [{varlist}] {cmd:using} {it:filename} [, {merge_options} {opt in(range)} {opt if(expression)} {opt relaxed} {opt asterisk_to_variable(string)} {opt sort(varlist)} {opt preserve_order} {opt keep_values} {opt compress}
{opt compress_string_to_numeric} {opt random_n(integer 0)} {opt batch_size(integer)}
{opt random_share(float 0.0)} {opt random_seed(integer 0)} {opt infer_schema_length(integer 10000)} {opt parse_dates}
{opt format(string)} {opt drop(varlist)} {opt drop_strl}
{opt cast(json)} {opt lax} {opt safe_int64} {opt binary_to_string}]

{phang}
Format-specific shortcuts for merge:

{p 8 17 2}
{cmd:pq merge_sas} {it:merge_type} [{varlist}] {cmd:using} {it:filename} [, {it:merge_options} {it:read_options}]

{p 8 17 2}
{cmd:pq merge_spss} {it:merge_type} [{varlist}] {cmd:using} {it:filename} [, {it:merge_options} {it:read_options}]

{p 8 17 2}
{cmd:pq merge_csv} {it:merge_type} [{varlist}] {cmd:using} {it:filename} [, {it:merge_options} {it:read_options}]

{phang}
Save Stata data to a file (default is Parquet):

{p 8 17 2}
{cmd:pq save} [{varlist}] {cmd:using} {it:filename} [, {opt replace} {opt if(expression)} {opt noautorename} {opt partition_by(varlist)} {opt compression(string)} {opt compression_level(integer)} {opt nopartitionoverwrite} {opt compress}
{opt compress_string_to_numeric} {opt chunk(integer 2147483647)} {opt stream} {opt consolidate}
{opt do_not_reload} {opt label} {opt statametadata} {opt format(string)} ]

{phang}
Format-specific shortcuts for save:

{p 8 17 2}
{cmd:pq save_spss} [{varlist}] {cmd:using} {it:filename} [, {it:save_options}]

{p 8 17 2}
{cmd:pq save_csv} [{varlist}] {cmd:using} {it:filename} [, {it:save_options}]

{phang}
Describe contents of a file:

{p 8 17 2}
{cmd:pq describe} {cmd:using} {it:filename} [, {opt quietly} {opt detailed} 
{opt asterisk_to_variable(string)} {opt format(string)} {opt infer_schema_length(integer 10000)} {opt parse_dates}]

{p 8 17 2}
{cmd:pq describe_sas} {cmd:using} {it:filename} [, {opt quietly} {opt detailed}]

{p 8 17 2}
{cmd:pq describe_spss} {cmd:using} {it:filename} [, {opt quietly} {opt detailed}]

{p 8 17 2}
{cmd:pq describe_csv} {cmd:using} {it:filename} [, {opt quietly} {opt detailed} {opt infer_schema_length(integer 10000)} {opt parse_dates}]

{phang}
Set the number of threads polars uses for the rest of the Stata session:

{p 8 17 2}
{cmd:pq set_threads} {it:#}

{marker description}{...}
{title:Description}

{pstd}
{cmd:pq} provides commands for working with Apache Parquet, SAS, SPSS, and CSV files in Stata. Parquet is a columnar storage file format 
designed to efficiently store and process large datasets. This package allows Stata users to directly read from
and write files used in other data science tools and platforms that support
this format, such as Python (pandas, polars), R, Spark, duckdb, and many others.

{pstd}
The package supports five main operations: {cmd:use} (load data), {cmd:append} (add to existing data), 
{cmd:merge} (join with existing data), {cmd:save} (write data), and {cmd:describe} (examine file structure).
Shortcuts {cmd:use_sas}, {cmd:use_spss}, {cmd:use_csv}, {cmd:merge_sas}, {cmd:merge_spss}, {cmd:merge_csv}, {cmd:save_spss}, {cmd:save_csv}, {cmd:describe_sas}, {cmd:describe_spss}, and {cmd:describe_csv} are provided for common
non-Parquet workflows.

{pstd}
{cmd:pq set_threads} {it:#} sets the number of threads polars uses (for reading, writing, filtering, etc.) for the
rest of the Stata session, by setting the {cmd:POLARS_MAX_THREADS} environment variable. By default polars uses all
available cores, so this is mainly useful to leave headroom on a shared machine or to get deterministic timings.
Polars builds its thread pool the first time it actually does any work and only checks {cmd:POLARS_MAX_THREADS} at
that point, so {cmd:pq set_threads} only has an effect if it is the {bf:first} {cmd:pq} command run in the session -
before any {cmd:pq use}, {cmd:append}, {cmd:merge}, {cmd:save}, {cmd:describe}, or {cmd:metadata}. If any of those
have already run, {cmd:pq set_threads} will display an error explaining that it is too late; restart Stata (or at
least reload the plugin) to change it. There are two ways to control the thread count, pick whichever fits your
workflow: (1) run {cmd:pq set_threads} {it:#} as the very first line of your Stata session/do-file, or (2) set the
{cmd:POLARS_MAX_THREADS} environment variable (to the OS, e.g. in a shell profile or launch script) before Stata
itself starts - useful when you cannot guarantee {cmd:pq set_threads} will run first, e.g. in batch jobs.

{pstd}
{bf:IMPORTANT NOTE FOR MAC ARM USERS}:

{pstd}
You may get an error message that is related to Mac Gatekeeper and restrictions on unsigned binaries. Unfortunately, preventing this 
requires a developer account that costs $99/year and I am not getting  the subscription.  If you want to use the plugin (pq.dylib),
you can do the following:

{p 4 8 2}1. Go to System Preferences/Settings → Privacy & Security

{p 4 8 2}2. Look for a message about the blocked dylib near the bottom

{p 4 8 2}3. Click "Allow Anyway" next to the blocked file

{p 4 8 2}4. You may need to authenticate with your password

{p 4 8 2}5. Try using the plugin again in Stata

{marker options}{...}
{title:Options}

{dlgtab:Options for pq use and pq append}

{phang}
{opt clear} specifies that it is okay to replace the data in memory, even though the current data have not been saved to disk. Only available with {cmd:pq use}.

{phang}
{opt in(range)} specifies a subset of rows to read. The format is {it:first/last} where {it:first} is the starting row (1-based indexing) 
and {it:last} is the ending row. For example, {cmd:in(10/20)} would read rows 10 through 20.   
Note that {cmd:in} happens after any random (n, share).

{phang}
{opt if(expression)} imports only rows that satisfy the specified condition. This filter is applied directly during reading
and can significantly improve performance compared to reading all data and then filtering in Stata. 
This will convert the standard Stata syntax to SQL for parquet filtering.  Generally, 
it will work exactly as Stata does.  However, note that {cmd:>} is interpreted
as in SQL, which is different than Stata (it will not include missing values as greater than any value).

{phang}
{opt relaxed} enables vertical relaxed concatenation when reading multiple files, allowing files with different schemas 
to be combined by converting columns to their supertype (e.g., if a column is int8 in one file and int16 in another, 
it will be converted to int16 in the final result).  This is relevant for reading data from hive
partitions or glob files (e.g. /path/*.parquet).

{phang}
{opt asterisk_to_variable(string)} when reading files with wildcard patterns (e.g., /file/*.parquet), creates a new variable 
with the specified name containing the part of the filename that matched the asterisk. For example, reading /file/2019.parquet 
and /file/2020.parquet would create a variable with values "2019" and "2020" for the respective records.

{phang}
{opt sort(varlist)} sorts the data by the specified variables during the read operation, which can be more efficient than 
sorting after loading all data into memory.  Again, per SQL and not Stata standards, nulls are 
not treated as greater than values.

{phang}
{opt preserve_order} preserves source row order while reading SAS and SPSS files (for example via
{cmd:pq use_sas} and {cmd:pq use_spss}).
This can be useful for deterministic ordering across runs. For parquet/csv input, this option is ignored (with a note).

{phang}
{opt keep_values} (SPSS) loads numeric variables that have SPSS value labels as their numeric codes, with the
labels attached as Stata value labels, instead of as strings holding the label text. Only integer codes can be
Stata value labels; other labelled codes keep their values without a label. For parquet/csv input, this option
is ignored (with a note).

{pstd}
Variable labels from SAS and SPSS files are applied on import, as are the SPSS file label and (with
{opt keep_values}) value labels; {opt nostatametadata} skips them. SPSS month-year (MOYR) and quarter-year (QYR)
variables are loaded as Stata {cmd:%tm} and {cmd:%tq} values, and week-year (WKYR) variables as the daily
date ({cmd:%td}) of the start of the week.

{phang}
{opt compress} enables compression of data during the read operation to reduce memory usage.
This is the equivalent of Stata's compress, but should be much faster. 

{phang}
{opt compress_string_to_numeric} automatically converts string variables to numeric when possible during the read operation
(e.g. when all the string values are numeric).  This is equivalent to {cmd:"destring, replace"} but should be much faster.

{phang}
{opt random_n(integer 0)} specifies the number of random rows to sample from the Parquet file. When specified,
only this many randomly selected rows will be loaded instead of all rows. Must be a positive integer.
Overrides {opt random_share()} if both are set.

{phang}
{opt random_share(real 0.0)} specifies the proportion of rows to randomly sample from the Parquet file.
The value should be between 0 and 1, where 0.1 would sample 10% of the rows. When specified,
this proportion of randomly selected rows will be loaded. 
Overridden by {opt random_n()} if both are set.

{phang}
{opt random_seed(integer 0)} sets the random seed for reproducible sampling when using {opt random_n()} or
{opt random_share()}. If not specified (or set to 0), sampling will use a different random seed each time,
resulting in different samples. Specify a positive integer to ensure the same random sample is selected
across multiple runs.

{phang}
{opt batch_size(integer)} controls the reader batch size used while importing. If omitted, SAS/SPSS reads
use an inferred default based on projected columns and row counts; CSV/Parquet defer to Polars defaults.
Smaller explicit values can reduce memory pressure and are useful for testing deterministic row-order behavior
with {opt preserve_order}.

{phang}
{opt infer_schema_length(integer 10000)} is available for CSV reads and controls how many rows are used to infer
column types. If set to {cmd:0}, Rust receives {cmd:None} and infers schema from the full file. For non-CSV
formats, this option is ignored.

{phang}
{opt parse_dates} enables CSV date/datetime inference while reading. For non-CSV formats, this option is ignored.

{phang}
{opt drop(varlist)} specifies variables to exclude from the import. Supports Stata-style wildcard patterns
using {cmd:*} and {cmd:?}. For example, {cmd:drop(weight*)} would exclude all variables whose names begin
with "weight", and {cmd:drop(x y z)} would exclude those three variables. This is applied after any
variable selection from the {varlist} and can be combined with {opt drop_strl}.

{phang}
{opt drop_strl} automatically excludes all strL variables (strings longer than 2045 characters) from the
import. This can be useful when strL columns are not needed and would slow down loading, since strL
variables require special batch processing. Can be combined with {opt drop()} to exclude additional
variables.

{phang}
{opt format(string)} overrides the input format for {cmd:pq use}/{cmd:pq append}/{cmd:pq merge}.
Supported values are {cmd:parquet}, {cmd:sas}, {cmd:spss}, and {cmd:csv}.
If omitted, the format is inferred from the file extension: {cmd:.sas7bdat} → sas,
{cmd:.sav}/{cmd:.zsav} → spss, {cmd:.csv} → csv, anything else → parquet.
The shortcut commands ({cmd:pq use_sas}, etc.) set this automatically.

{phang}
{opt fast} enables cached "describe+read" behavior for smaller files to avoid a second file pass.
Only available with {cmd:pq use}.

{phang}
{opt cast(json)} specifies type casts to apply on load as a JSON object, e.g. {cmd:cast({"col":"int32"})}.
Keys are column names; values are target types ({cmd:int32}, {cmd:int64}, {cmd:float32}, {cmd:float64}, {cmd:string}, etc.).
By default, a cast that fails on any value returns an error. Use {opt lax} to produce nulls instead.

{phang}
{opt lax} makes {opt cast()} non-strict: values that cannot be converted become missing rather than causing an error.

{phang}
{opt safe_int64} Stata has no native 64-bit integer type, so Parquet {cmd:Int64}/{cmd:UInt64} columns
are stored as Stata doubles. Doubles only preserve integer precision up to +/-2^53, so larger values
silently lose precision and distinct values can become indistinguishable. By default, {cmd:pq use}/{cmd:pq append}
returns an error naming any column(s) whose values fall outside that range. Pass {opt safe_int64} to instead
automatically load the affected column(s) as strings (equivalent to {cmd:cast({"col":"string"})} for those columns).

{phang}
{opt binary_to_string} decodes binary columns (Parquet {cmd:Binary} type) as strings rather than dropping them.
Without this option, binary columns are silently dropped on import.

{phang}
{opt nostatametadata} skips restoring variable labels, value labels, notes, display formats, and storage
types that were saved with {opt statametadata} (see {cmd:pq save}). By default this information is restored
automatically when the file has it; use {opt nostatametadata} to load the raw data only.

{phang}
{opt metadata_only} applies a Parquet file's saved labels, value labels, notes, formats, and storage types
to data already in memory, without re-reading the file's data. Narrow use case: only valid with {cmd:pq use}
(not {opt append}), only for Parquet files, and only when matching data is already loaded.

{dlgtab:Options for pq merge}

{phang}
{it:merge_type} specifies the type of merge operation. Standard Stata merge types are supported: {cmd:1:1}, {cmd:1:m}, {cmd:m:1}, and {cmd:m:m}.

{phang}
{it:merge_options} are the standard options available with Stata's {cmd:merge} command, including:

{phang2}
{opt assert(results)} specifies the required match results.

{phang2}
{opt generate(newvar)} specifies the name of the variable that will mark the merge results.

{phang2}
{opt nogenerate} specifies that the merge-result variable not be created.

{phang2}
{opt force} allows the merge to proceed even when the key variables have different storage types.

{phang2}
{opt keep(results)} specifies which observations to keep after merging.

{phang2}
{opt keepusing(varlist)} specifies which variables from the using dataset to keep.

{phang2}
{opt nolabels} specifies that value labels not be copied from the using dataset.

{phang2}
{opt nonotes} specifies that notes not be copied from the using dataset.

{phang2}
{opt replace} specifies that matching variables in the master dataset be replaced with values from the using dataset.

{phang2}
{opt noreport} specifies that the merge table not be displayed.

{phang2}
{opt sorted} specifies that the datasets are already sorted by the key variables.

{phang2}
{opt update} specifies that missing values in the master dataset be replaced with values from the using dataset.

{phang}
All read options except {opt clear} and {opt fast} are available with {cmd:pq merge}.
This will load the data using {cmd:pq use} in a temporary frame, {cmd:save} it to a temporary dta file, and then run the specified {cmd:merge}.

{dlgtab:Options for pq save}

{phang}
{opt replace} permits {cmd:pq save} to overwrite an existing Parquet file.

{phang}
{opt if(expression)} saves only rows that satisfy the specified condition. Note that {cmd:>} is interpreted
as in SQL, which is different than Stata (it will not include missing values as greater than any value).

{phang}
{opt noautorename} prevents automatic renaming of variables based on Parquet metadata stored in variable labels.
By default, variables that were renamed when imported will be restored to their original Parquet column names when saved.

{phang}
{opt partition_by(varlist)} creates a partitioned Parquet dataset, splitting the data into separate files based on 
the unique values of the specified variables. This can improve query performance for large datasets.

{phang}
{opt compression(string)} specifies the compression algorithm to use in the saved parquet file.
Options are {cmd:"lz4"}, {cmd:"uncompressed"}, 
{cmd:"snappy"}, {cmd:"gzip"}, {cmd:"lzo"}, {cmd:"brotli"}, {cmd:"zstd"}, or {cmd:""} (default, which uses zstd).

{phang}
{opt compression_level(integer)} specifies the compression level for algorithms that support it. Valid ranges depend 
on the compression algorithm: zstd (1-22), brotli (0-11), gzip (0-9). Default is -1 (use algorithm default).

{phang}
{opt nopartitionoverwrite} prevents overwriting existing partitions when saving partitioned datasets. 
By default, existing partitions will be overwritten. Not overwriting a partition can be useful to add an
additional file to a partition (like a new year of data) without overwriting the existing data.

{phang}
{opt compress} enables compression of data during the write operation.

{phang}
{opt compress_string_to_numeric} automatically converts string variables to numeric when possible during the write operation.

{phang}
{opt label} saves labeled variables as strings.

{phang}
{opt statametadata} saves variable labels, value labels, notes, display formats, and storage types (byte,
int, long, float, double, etc.) along with the data. This information is restored automatically the next
time the file is loaded with {cmd:pq use} (unless {opt nostatametadata} is specified), so columns come back
labeled and typed the same way they were saved. Cannot be combined with {opt label}.

{pstd}
Variables with a daily-date format ({cmd:%td}) are saved as Parquet {cmd:DATE} columns, and {cmd:%tc} as
timestamps. Other period formats ({cmd:%tw}, {cmd:%tm}, {cmd:%tq}, {cmd:%th}, {cmd:%ty}, {cmd:%tb}) count
weeks, months, quarters, etc. rather than days, so they are saved as plain integers; use {opt statametadata}
to restore their display format on {cmd:pq use}.

{phang}
{opt chunk(integer 2147483647)} sets maximum rows per chunk for streaming writes.

{phang}
{opt stream} enables low-memory chunked writing.

{phang}
{opt consolidate} combines chunked parquet output files into one file after streaming.

{phang}
{opt do_not_reload} with {opt stream} keeps memory clear after write instead of reloading the original data.

{phang}
{opt format(string)} sets the output format for {cmd:pq save}. If omitted, format is inferred from the file extension: {cmd:.sav}/{cmd:.zsav} → {cmd:spss}; {cmd:.csv} → {cmd:csv}; anything else → {cmd:parquet}. Supported values: {cmd:parquet}, {cmd:spss}, {cmd:csv}.


{dlgtab:Options for pq describe}

{phang}
{opt quietly} suppresses display of column information, but stores results in return values
for programmatic use.

{phang}
{opt detailed} provides more detailed information about each column, including string lengths for string columns.

{phang}
{opt asterisk_to_variable(string)} when describing files with wildcard patterns, shows information about the variable 
that would be created from the asterisk pattern.

{phang}
{opt format(string)} sets the input format for {cmd:pq describe}. Supported values are {cmd:parquet}, {cmd:sas}, {cmd:spss}, and {cmd:csv}.

{phang}
{opt infer_schema_length(integer 10000)} is used for CSV describe operations to control schema inference. If set to {cmd:0}, Rust receives {cmd:None} and scans the full CSV for inference. For non-CSV formats, this option is ignored.

{phang}
{opt parse_dates} enables CSV date/datetime inference during describe. For non-CSV formats, this option is ignored.

{marker examples}{...}
{title:Examples}

{dlgtab:Setting the thread count}

{pstd}Limit polars to 4 threads before doing anything else with {cmd:pq} (must be the first {cmd:pq} command run):{p_end}
{phang2}{cmd:. pq set_threads 4}{p_end}
{phang2}{cmd:. pq use using example.parquet, clear}{p_end}

{pstd}Equivalently, set the environment variable before Stata itself starts (e.g. in a shell profile or
batch-launch script), instead of calling {cmd:pq set_threads}:{p_end}
{phang2}{cmd:$ export POLARS_MAX_THREADS=4}{p_end}

{dlgtab:Loading data}

{pstd}Load a Parquet file into Stata:{p_end}
{phang2}{cmd:. pq use using example.parquet, clear}{p_end}

{pstd}Load only specific variables:{p_end}
{phang2}{cmd:. pq use id name age using example.parquet, clear}{p_end}

{pstd}Load with a filter condition:{p_end}
{phang2}{cmd:. pq use using example.parquet, clear if(age > 30)}{p_end}

{pstd}Load a subset of rows:{p_end}
{phang2}{cmd:. pq use using example.parquet, clear in(101/200)}{p_end}

{pstd}Load with compression and optimization:{p_end}
{phang2}{cmd:. pq use using large_file.parquet, clear compress compress_string_to_numeric}{p_end}

{pstd}Load and sort data during read:{p_end}
{phang2}{cmd:. pq use using unsorted.parquet, clear sort(id date)}{p_end}

{dlgtab:Random sampling}
{pstd}Load a random sample of 1000 rows:{p_end}
{phang2}{cmd:. pq use using large_dataset.parquet, clear random_n(1000)}{p_end}
{pstd}Load a random 10% sample of the data:{p_end}
{phang2}{cmd:. pq use using large_dataset.parquet, clear random_share(0.1)}{p_end}
{pstd}Load a reproducible random sample using a seed:{p_end}
{phang2}{cmd:. pq use using large_dataset.parquet, clear random_n(500) random_seed(12345)}{p_end}
{pstd}Load a reproducible random percentage with seed:{p_end}
{phang2}{cmd:. pq use using large_dataset.parquet, clear random_share(0.05) random_seed(98765)}{p_end}
{pstd}Note: If both random_n and random_share are specified, random_share will be ignored:{p_end}
{phang2}{cmd:. pq use using large_dataset.parquet, clear random_n(800) random_share(0.2)}{p_end}
{phang2}{cmd:// This will load exactly 800 random rows, ignoring the 20% specification}

{dlgtab:Dropping variables on import}

{pstd}Load a file but exclude specific variables:{p_end}
{phang2}{cmd:. pq use using example.parquet, clear drop(weight height)}{p_end}

{pstd}Load a file but exclude variables matching a pattern:{p_end}
{phang2}{cmd:. pq use using example.parquet, clear drop(temp_*)}{p_end}

{pstd}Load a file but exclude all strL (long string) variables:{p_end}
{phang2}{cmd:. pq use using example.parquet, clear drop_strl}{p_end}

{pstd}Combine drop_strl with drop() to exclude strL variables and additional variables:{p_end}
{phang2}{cmd:. pq use using example.parquet, clear drop_strl drop(notes)}{p_end}

{dlgtab:Appending data}

{pstd}Append a Parquet file to existing data:{p_end}
{phang2}{cmd:. pq append using additional_data.parquet}{p_end}

{pstd}Append with filtering:{p_end}
{phang2}{cmd:. pq append using new_data.parquet, if(year == 2024)}{p_end}

{dlgtab:Merging data}

{pstd}Perform a 1:1 merge with a Parquet file:{p_end}
{phang2}{cmd:. pq merge 1:1 id using lookup_table.parquet, generate(_merge)}{p_end}

{pstd}Perform a many-to-one merge keeping only matches:{p_end}
{phang2}{cmd:. pq merge m:1 category_id using categories.parquet, keep(match) nogenerate}{p_end}

{pstd}Merge with specific variables and filtering:{p_end}
{phang2}{cmd:. pq merge 1:m customer_id using transactions.parquet, keepusing(amount date) if(amount > 100)}{p_end}

{pstd}Merge from CSV with CSV-specific read options:{p_end}
{phang2}{cmd:. pq merge_csv 1:1 id using lookup.csv, infer_schema_length(0) parse_dates}{p_end}

{dlgtab:Working with multiple files}

{pstd}Load multiple files with wildcard pattern:{p_end}
{phang2}{cmd:. pq use using /data/sales_*.parquet, clear asterisk_to_variable(year)}{p_end}

{pstd}Load with relaxed schema merging:{p_end}
{phang2}{cmd:. pq use using /data/*.parquet, clear relaxed}{p_end}

{dlgtab:Describing files}

{pstd}Describe contents of a Parquet file:{p_end}
{phang2}{cmd:. pq describe using example.parquet}{p_end}

{pstd}Describe with detailed information:{p_end}
{phang2}{cmd:. pq describe using example.parquet, detailed}{p_end}

{pstd}Describe CSV with full-file schema inference:{p_end}
{phang2}{cmd:. pq describe_csv using example.csv, infer_schema_length(0)}{p_end}

{dlgtab:Saving data}

{pstd}Save data as a Parquet file:{p_end}
{phang2}{cmd:. pq save using newfile.parquet, replace}{p_end}

{pstd}Save only specific variables:{p_end}
{phang2}{cmd:. pq save id name income using newfile.parquet, replace}{p_end}

{pstd}Save with a filter condition:{p_end}
{phang2}{cmd:. pq save using filtered.parquet, replace if(age >= 18)}{p_end}

{pstd}Save with compression:{p_end}
{phang2}{cmd:. pq save using compressed.parquet, replace compression(zstd) compression_level(9)}{p_end}

{pstd}Save with labels, notes, formats, and storage types preserved for the next load:{p_end}
{phang2}{cmd:. pq save using labeled.parquet, replace statametadata}{p_end}

{pstd}Save as partitioned dataset:{p_end}
{phang2}{cmd:. pq save using /output/partitioned_data, replace partition_by(year region)}{p_end}

{pstd}Save with optimization options:{p_end}
{phang2}{cmd:. pq save using optimized.parquet, replace compress compress_string_to_numeric}{p_end}

{marker remarks}{...}
{title:Remarks}

{pstd}
This package uses Polars (a fast DataFrame library written in Rust) through a Stata plugin interface to provide
efficient reading and writing of Parquet files. The implementation supports various data types including
string, numeric, datetime, date, time, and strL variables.

{pstd}
When you import a Parquet file with {cmd:pq use}, the original column names from the Parquet file
are stored as variable labels with the format {cmd:{parquet_name:original_name}}.
When you later save the data with {cmd:pq save}, these columns will be automatically renamed back
to their original Parquet names unless you specify the {opt noautorename} option.

{pstd}
Binary columns in Parquet files are dropped on import unless {opt binary_to_string} is specified, which decodes them as string variables.

{pstd}
Parquet {cmd:DECIMAL}, {cmd:FLOAT16} and 128-bit integer columns are loaded as doubles. Columns of types Stata
cannot hold (lists, structs, durations, etc.) are dropped on import with a message; use {opt cast()} to load
one as a supported type where Polars can convert it.

{pstd}
Parquet files written by R (e.g. via {cmd:haven} or {cmd:arrow}) may contain columns with Arrow extension types such as {cmd:arrow.r.vctrs} (used for labelled variables). These are automatically loaded as their underlying storage type (typically {cmd:double}); value label metadata is not preserved.

{pstd}
The {opt if()} condition syntax uses SQL-style comparisons, which differ from Stata in that missing values 
are not considered greater than any value when using the {cmd:>} operator.

{pstd}
Partitioned datasets created with {opt partition_by()} organize data into separate files based on the unique 
combinations of the partitioning variables, which can significantly improve query performance for large datasets.

{pstd}
The {cmd:pq merge} command loads the Parquet file into a temporary frame, converts it to a temporary Stata dataset,
and then performs a standard Stata merge operation with all the usual merge options and functionality.

{pstd}
The compression options ({opt compress} and {opt compress_string_to_numeric}) can significantly improve performance
and reduce memory usage, especially when working with large datasets or datasets with many string variables that
could be converted to numeric.

{pstd}
{cmd:pq use} automatically picks the smallest safe numeric storage type (byte, int, long) for integer
columns based on the values in the file, without needing {opt compress}. If the file was saved with
{opt statametadata}, the original Stata storage type is used as well, so columns come back exactly as
they were saved.

{pstd}
String variables longer than 2045 characters are automatically converted to strL format during import.

{marker returned}{...}
{title:Returned values}

{pstd}
{cmd:pq describe} returns the following in {cmd:r()}:

{synoptset 20 tabbed}{...}
{p2col 5 20 24 2: Scalars}{p_end}
{synopt:{cmd:r(n_rows)}}Number of rows in the Parquet file{p_end}
{synopt:{cmd:r(n_columns)}}Number of columns in the Parquet file{p_end}

{synoptset 20 tabbed}{...}
{p2col 5 20 24 2: Macros}{p_end}
{synopt:{cmd:r(name_#)}}Name of column # (where # goes from 1 to the number of columns){p_end}
{synopt:{cmd:r(type_#)}}Data type of column #{p_end}
{synopt:{cmd:r(rename_#)}}Rename information for column # (if available){p_end}
{synopt:{cmd:r(string_length_#)}}String length for string columns (if detailed option specified){p_end}

{marker technical}{...}
{title:Technical notes}

{pstd}
The package requires a companion plugin that must be installed in Stata's PLUS directory.
The plugin files (pq.dll for Windows, pq.so for Linux, pq.dylib for macOS) must be properly installed
for the package to function. 

{pstd}
The package works with Stata 16.0 and later versions.

{pstd}
String variables longer than 2045 characters are automatically converted to strL format during import.
For strL variables, the package uses a special processing method that reads the string data in batches
for optimal performance.

{pstd}
The package automatically handles data type conversion and recasting when appending or merging data
with different but compatible types (e.g., byte to int, int to long, float to double).

{marker acknowledgments}{...}
{title:Acknowledgments}

{pstd}
This package uses the Polars library for Parquet file handling, which is built using Rust and provides
excellent performance for large datasets.

{marker author}{...}
{title:Author}

{pstd}
{it:Jon Rothbaum}

{pstd}
{it:U.S. Census Bureau}

{pstd}
stata_parquet_io package. Version 4.0.7.

{pstd}
For bug reports, feature requests, or other issues, please see {it:https://github.com/jrothbaum/stata_parquet_io}.
