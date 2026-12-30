//	Regression tests for issues reported against pq 4.0.6:
//	  1. SPSS value labels / variable labels / period dates; pq save of %tm etc.
//	  2. DECIMAL loaded as missing; list/struct columns
//	  3. preserve_order ignored on fast-cached SAS/SPSS reads
//	  4. clear all + pq save crash (plugin unloaded with live threads)
//	  5. AnonymousScan panic on SAS/SPSS files over auto_fast_limit_mb
//	     (forced here on small files with the auto_fast_limit_mb(0) developer option)
set varabbrev off
clear all


//	---------------------------------------------------------------------
//	1a. SPSS: value labels, variable labels, %tm/%tq
//	---------------------------------------------------------------------
//	fixes_labels.sav is written by fixes_4_0_6_data.py (no `export spss` here).

//	Default: labelled numerics arrive as their label text (unchanged behavior),
//	but variable labels now come through.
pq use_spss using "fixes_labels.sav", clear
confirm string variable x
assert x[1] == "low" & x[3] == "high"
assert `"`: variable label x'"' == "X variable"
assert `"`: variable label y'"' == "Y variable"
assert `"`: variable label m'"' == "Month"
assert `"`: value label x'"' == ""
di "PASS 1a: variable labels on default SPSS read"

//	Month and quarter dates are Stata periods, not raw SPSS seconds.
assert m[1] == tm(2020m2) & m[3] == tm(2020m4)
assert q[1] == tq(2020q2) & q[3] == tq(2020q4)
assert "`: format m'" == "%tm"
assert "`: format q'" == "%tq"
di "PASS 1a: SPSS MOYR/QYR -> %tm/%tq"

//	keep_values: numeric codes with Stata value labels attached.
pq use_spss using "fixes_labels.sav", clear keep_values
confirm numeric variable x
assert x[1] == 1 & x[3] == 3
local vl : value label x
assert "`vl'" != ""
assert `"`: label `vl' 1'"' == "low"
assert `"`: label `vl' 3'"' == "high"
assert `"`: variable label x'"' == "X variable"
di "PASS 1a: keep_values"

//	nostatametadata skips labels but still fixes period values.
pq use_spss using "fixes_labels.sav", clear nostatametadata
assert `"`: variable label x'"' == ""
assert m[1] == tm(2020m2)
di "PASS 1a: nostatametadata on SPSS"


//	---------------------------------------------------------------------
//	1b. pq save writes %tm/%tq/%ty as integers, not parquet DATE
//	---------------------------------------------------------------------
clear
set obs 2
gen int m = tm(2020m2)
format m %tm
gen int q = tq(2020q1)
format q %tq
gen int yr = 2020
format yr %ty
gen long d = td(01feb2020)
format d %td
pq save using "fixes_periods.parquet", replace

pq use using "fixes_periods.parquet", clear nostatametadata
assert m[1] == 721
assert q[1] == tq(2020q1)
assert yr[1] == 2020
assert d[1] == td(01feb2020)
assert "`: format d'" == "%td"
assert "`: format m'" != "%td"
di "PASS 1b: %tm/%tq/%ty saved as integers, %td as date"

//	The nostatametadata read above dropped the formats; set them again.
format m %tm
format q %tq
format yr %ty
pq save using "fixes_periods_meta.parquet", replace statametadata
pq use using "fixes_periods_meta.parquet", clear
assert m[1] == 721
assert "`: format m'" == "%tm"
assert "`: format yr'" == "%ty"
di "PASS 1b: statametadata restores period formats"


//	---------------------------------------------------------------------
//	2. DECIMAL -> double; list/struct dropped with a message
//	---------------------------------------------------------------------
pq use using "unsupported_types.parquet", clear
assert _N == 3
confirm numeric variable v
assert abs(v[1] - 1.25) < 1e-9
assert abs(v[2] - 2.25) < 1e-9
assert missing(v[3])
capture confirm variable l
assert _rc != 0
capture confirm variable s
assert _rc != 0
assert id[3] == 3
di "PASS 2: decimal loaded, list/struct dropped"


//	---------------------------------------------------------------------
//	3/5. SPSS preserve_order, cached (limit 100) and non-cached (limit 0)
//	---------------------------------------------------------------------
clear
set obs 1000000
gen long id = _n
gen double z = runiform()
pq save_spss "fixes_order.sav", replace

foreach limit in 100 0 {
	forvalues rep = 1/3 {
		pq use_spss using "fixes_order.sav", clear auto_fast_limit_mb(`limit') preserve_order
		assert _N == 1000000
		assert id == _n
	}
	pq use_spss using "fixes_order.sav", clear auto_fast_limit_mb(`limit') in(1/10)
	assert _N == 10
	pq use_spss using "fixes_order.sav", clear auto_fast_limit_mb(`limit') sort(-id) in(1/5)
	assert _N == 5
	assert id[1] == 1000000 & id[5] == 999996
	pq use_spss using "fixes_order.sav", clear auto_fast_limit_mb(`limit') random_n(1000) random_seed(7)
	assert _N == 1000
	pq use_spss using "fixes_order.sav", clear auto_fast_limit_mb(`limit') if(id <= 100)
	assert _N == 100
	pq use_spss using "fixes_labels.sav", clear auto_fast_limit_mb(`limit') keep_values
	assert `"`: label (x) 1'"' == "low"
	assert m[1] == tm(2020m2)
	clear
	set obs 1000
	gen long id = _n * 7
	pq merge_spss 1:1 id using "fixes_order.sav", auto_fast_limit_mb(`limit') ///
		keepusing(z) keep(match) nogenerate
	assert _N == 1000
	assert !missing(z)
	di "PASS 3/5: SPSS preserve_order/in/sort/random_n/if/labels/merge, auto_fast_limit_mb `limit'"
}


//	---------------------------------------------------------------------
//	SAS: labels (1), preserve_order cached and non-cached (3/5)
//	---------------------------------------------------------------------
local sas_dir "C:\Users\jonro\OneDrive\Documents\Coding\polars_readstat_rs\tests\sas\data"
local sas_ff "C:\Users\jonro\OneDrive\Documents\Coding\polars_readstat\crates\polars_readstat_rs\tests\sas\data\too_big\ffpub25.sas7bdat"

pq use_sas using "`sas_dir'\data_pandas\airline.sas7bdat", clear
assert `"`: variable label YEAR'"' == "year"
assert `"`: variable label Y'"' == "level of output"
di "PASS 1: SAS variable labels"

//	~16 MB file; Stata's own reader is the reference for file order.
import sas using "`sas_ff'", clear
local n_ff = _N
tempfile ff_ref
save `ff_ref'
foreach limit in 100 0 {
	forvalues rep = 1/3 {
		pq use_sas using "`sas_ff'", clear auto_fast_limit_mb(`limit') preserve_order
		assert _N == `n_ff'
		cf _all using `ff_ref'
	}
	pq use_sas using "`sas_ff'", clear auto_fast_limit_mb(`limit') random_n(50) random_seed(3)
	assert _N == 50
	di "PASS 3/5: SAS preserve_order and random_n, auto_fast_limit_mb `limit'"
}


//	---------------------------------------------------------------------
//	4. clear all between pq calls (plugin unloaded with live threads)
//	---------------------------------------------------------------------
forvalues i = 1/40 {
	clear all
	qui set obs 50000
	gen x = _n
	qui pq save using "fixes_clearall.parquet", replace
	qui pq use using "fixes_clearall.parquet", clear
}
assert _N == 50000
di "PASS 4: 40 x (clear all + pq save + pq use)"


foreach f in fixes_periods.parquet fixes_periods_meta.parquet ///
		fixes_order.sav fixes_clearall.parquet {
	capture erase "`f'"
}
di "All 4.0.6 fix tests passed."
