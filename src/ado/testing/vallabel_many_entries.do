set varabbrev off

//	Value labels with many entries and many labels must round trip with
//	statametadata. The staged per-entry macros nest label and entry
//	indexes; under the old prefix (pq_meta_vallabel_defn_code_<m>_<i>)
//	they overflowed Stata's 31-character macro-name limit at 100 entries
//	(or 10 for the 10th+ label). Now pq_meta_vlcode_<m>_<i>.

tempfile f

clear
set obs 300
gen long id = _n

//	One big label: 250 entries, sparse and negative codes included.
gen int big = mod(_n, 250) * 3 - 30
forvalues i = 0/249 {
	local code = `i' * 3 - 30
	label define big_lbl `code' `"Entry `i' "quoted" text"', add
}
label values big big_lbl

//	Twelve labels with 20 entries each.
forvalues m = 1/12 {
	gen byte v`m' = mod(_n, 20) + 1
	forvalues i = 1/20 {
		label define lbl_`m' `i' "label `m' value `i'", add
	}
	label values v`m' lbl_`m'
}

//	A label shared by two variables, with a code too wide for %9.0g.
gen long wide1 = 1
gen long wide2 = 2
label define wide_lbl 1 "one" 2 "two" 1000000000 "billion" -2000000000 "neg"
label values wide1 wide_lbl
label values wide2 wide_lbl

//	Snapshot every definition to compare against after reload.
local all_labels big_lbl wide_lbl
forvalues m = 1/12 {
	local all_labels `all_labels' lbl_`m'
}
foreach l of local all_labels {
	quietly label list `l'
	local min_`l' = r(min)
	local max_`l' = r(max)
	local k_`l' = r(k)
}
local t_big_150 : label big_lbl 150
local t_wide_bn : label wide_lbl 1000000000
local t_wide_neg : label wide_lbl -2000000000

pq save "`f'.parquet", replace statametadata
label drop _all

pq use "`f'.parquet", clear
assert _N == 300

foreach l of local all_labels {
	quietly label list `l'
	assert r(min) == `min_`l''
	assert r(max) == `max_`l''
	assert r(k) == `k_`l''
}
assert `k_big_lbl' == 250

local vl : value label big
assert "`vl'" == "big_lbl"
local vl : value label wide2
assert "`vl'" == "wide_lbl"
forvalues m = 1/12 {
	local vl : value label v`m'
	assert "`vl'" == "lbl_`m'"
	local t : label lbl_`m' 17
	assert "`t'" == "label `m' value 17"
}

local t : label big_lbl 150
assert `"`t'"' == `"`t_big_150'"'
assert `"`t'"' == `"Entry 60 "quoted" text"'
local t : label wide_lbl 1000000000
assert "`t'" == "billion"
assert "`t'" == "`t_wide_bn'"
local t : label wide_lbl -2000000000
assert "`t'" == "neg"
assert "`t'" == "`t_wide_neg'"

di as text "vallabel_many_entries: PASSED"
