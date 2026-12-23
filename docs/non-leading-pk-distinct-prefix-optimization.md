# Phoenix optimization proposal: `DISTINCT` on a non-leading PK column

## Summary

Optimize unrestricted, key-only queries such as:

```sql
SELECT DISTINCT ORGANIZATION_ID FROM T;
```

when `ORGANIZATION_ID` is preceded by one or more **user-declared primary-key columns**:

```text
PK (P1, P2, ORGANIZATION_ID, TRAILING_KEY...)
```

For salted tables, the physical key is conceptually:

```text
(_SALT, P1, P2, ORGANIZATION_ID, TRAILING_KEY...)
```

The server can seek over rows sharing the physical prefix through `ORGANIZATION_ID`, producing one representative per physical prefix. Existing unordered aggregation can then deduplicate by only the logical SQL key, `ORGANIZATION_ID`.

This is a Phoenix performance enhancement. It does not change SQL results.

## Important clarification: salt is already handled

A hidden salt byte does not, by itself, make the first declared PK column an unsupported non-leading column.

Phoenix already optimizes this salted declaration:

```text
Declared PK: (ORGANIZATION_ID, EVENT_ID)
Physical key: (_SALT, ORGANIZATION_ID, EVENT_ID)
```

for:

```sql
SELECT DISTINCT ORGANIZATION_ID FROM T;
```

The server emits one representative per physical `(_SALT, ORGANIZATION_ID)` prefix, and Phoenix merges/deduplicates organizations across salt buckets. A live plan for a 20-bucket table showed:

```text
SERVER DISTINCT PREFIX FILTER OVER [ORGANIZATION_ID]
SERVER AGGREGATE INTO ORDERED DISTINCT ROWS BY [ORGANIZATION_ID]
CLIENT MERGE SORT
```

The missing optimization applies only when the selected column has preceding **logical/user-declared** PK columns:

```text
Declared PK: (P1, P2, ORGANIZATION_ID, EVENT_ID)
Physical salted key: (_SALT, P1, P2, ORGANIZATION_ID, EVENT_ID)
```

Salted and unsalted tables should both be supported, but salting is not the reason the current query is unsupported.

## Live query-plan validation

The current behavior was validated directly in:

```text
Falcon instance: test1-uswest2
Functional domain: core4
Service instance: fkp-hbase2a
Kubernetes cluster: sam-bigdata4
Pod: bdval-0
Phoenix/HBase client release: 14.2.69
```

The following plans distinguish the already-supported cases from the missing optimization.

### Unrestricted `DISTINCT` on a non-leading declared PK column

`INSIGHTS.SAQL_HAMMER_PRE_POST` has:

```text
PK (CORE_APP_INSTANCE, ORGANIZATION_ID, USER_ID, QUERY_HASH)
```

For:

```sql
SELECT /*+ NO_INDEX NO_CACHE */ DISTINCT ORGANIZATION_ID
FROM INSIGHTS.SAQL_HAMMER_PRE_POST;
```

Phoenix produced:

```text
CLIENT 1-CHUNK PARALLEL 1-WAY FULL SCAN
    OVER INSIGHTS.SAQL_HAMMER_PRE_POST
SERVER FILTER BY EMPTY COLUMN ONLY
SERVER AGGREGATE INTO DISTINCT ROWS BY [ORGANIZATION_ID]
CLIENT MERGE SORT
```

`QUERY_OPTIMIZER.CUSTOM_COST_RATE_SAVES` has:

```text
PK (SINGLE_OR_BULK, ORGANIZATION_ID, KEY_PREFIX, SAVE_TYPE)
```

For:

```sql
SELECT /*+ NO_INDEX NO_CACHE */ DISTINCT ORGANIZATION_ID
FROM QUERY_OPTIMIZER.CUSTOM_COST_RATE_SAVES;
```

Phoenix produced:

```text
CLIENT 1-CHUNK PARALLEL 1-WAY FULL SCAN
    OVER QUERY_OPTIMIZER.CUSTOM_COST_RATE_SAVES
SERVER FILTER BY EMPTY COLUMN ONLY
SERVER AGGREGATE INTO DISTINCT ROWS BY [ORGANIZATION_ID]
CLIENT MERGE SORT
```

Neither plan contains:

```text
SERVER DISTINCT PREFIX FILTER
```

These plans validate the optimization gap: Phoenix scans all physical rows and performs unordered aggregation by `ORGANIZATION_ID`.

### First declared PK column is already optimized

For:

```sql
SELECT /*+ NO_INDEX NO_CACHE */ DISTINCT CORE_APP_INSTANCE
FROM INSIGHTS.SAQL_HAMMER_PRE_POST;
```

Phoenix produced:

```text
CLIENT 1-CHUNK PARALLEL 1-WAY FULL SCAN
    OVER INSIGHTS.SAQL_HAMMER_PRE_POST
SERVER FILTER BY EMPTY COLUMN ONLY
SERVER DISTINCT PREFIX FILTER OVER [CORE_APP_INSTANCE]
SERVER AGGREGATE INTO ORDERED DISTINCT ROWS BY [CORE_APP_INSTANCE]
```

For:

```sql
SELECT /*+ NO_INDEX NO_CACHE */ DISTINCT SINGLE_OR_BULK
FROM QUERY_OPTIMIZER.CUSTOM_COST_RATE_SAVES;
```

Phoenix similarly produced:

```text
SERVER DISTINCT PREFIX FILTER OVER [SINGLE_OR_BULK]
SERVER AGGREGATE INTO ORDERED DISTINCT ROWS BY [SINGLE_OR_BULK]
```

### A single equality constraint makes the second PK column eligible

For:

```sql
SELECT /*+ NO_INDEX NO_CACHE */ DISTINCT ORGANIZATION_ID
FROM INSIGHTS.SAQL_HAMMER_PRE_POST
WHERE CORE_APP_INSTANCE = '0000000000';
```

Phoenix produced:

```text
CLIENT 1-CHUNK PARALLEL 1-WAY RANGE SCAN
    OVER INSIGHTS.SAQL_HAMMER_PRE_POST ['0000000000']
SERVER FILTER BY EMPTY COLUMN ONLY
SERVER DISTINCT PREFIX FILTER OVER [ORGANIZATION_ID]
SERVER AGGREGATE INTO ORDERED DISTINCT ROWS BY [ORGANIZATION_ID]
```

The equivalent query on `CUSTOM_COST_RATE_SAVES` with:

```sql
WHERE SINGLE_OR_BULK = 'S'
```

produced the same optimized shape. This confirms that Phoenix permits the PK gap when the preceding declared PK column is constant.

### A multi-valued `IN` does not make the second PK column eligible

For:

```sql
SELECT /*+ NO_INDEX NO_CACHE */ DISTINCT ORGANIZATION_ID
FROM INSIGHTS.SAQL_HAMMER_PRE_POST
WHERE CORE_APP_INSTANCE IN ('0000000000', '0000000001');
```

Phoenix produced:

```text
CLIENT 1-CHUNK PARALLEL 1-WAY SKIP SCAN ON 2 KEYS
    OVER INSIGHTS.SAQL_HAMMER_PRE_POST
SERVER FILTER BY EMPTY COLUMN ONLY
SERVER AGGREGATE INTO DISTINCT ROWS BY [ORGANIZATION_ID]
CLIENT MERGE SORT
```

The equivalent `CUSTOM_COST_RATE_SAVES` query with:

```sql
WHERE SINGLE_OR_BULK IN ('S', 'B')
```

also used a two-key skip scan without `DistinctPrefixFilter`. A physical `SKIP SCAN` over input ranges is therefore distinct from the proposed loose physical-prefix filtering.

### Salted first-declared tenant column is already optimized

`DECISION_TABLE.DATA_SET_V3` has the conceptual physical key:

```text
(_SALT, ORGANIZATION_ID, DECISION_TABLE,
 LAST_REFRESH_DATE, HASH_KEY, VERSION_NUMBER)
```

For:

```sql
SELECT /*+ NO_INDEX NO_CACHE */ DISTINCT ORGANIZATION_ID
FROM DECISION_TABLE.DATA_SET_V3;
```

Phoenix produced:

```text
CLIENT 165-CHUNK PARALLEL 165-WAY FULL SCAN
    OVER DECISION_TABLE.DATA_SET_V3
SERVER FILTER BY EMPTY COLUMN ONLY
SERVER DISTINCT PREFIX FILTER OVER [ORGANIZATION_ID]
SERVER AGGREGATE INTO ORDERED DISTINCT ROWS BY [ORGANIZATION_ID]
CLIENT MERGE SORT
```

This directly confirms that the hidden salt field does not create the unsupported case. Phoenix already skips physical `(_SALT, ORGANIZATION_ID)` prefixes and merges duplicate organizations across salt buckets and regions. `165-CHUNK` reflects the current region layout, not the number of salt buckets.

### Validated behavior matrix

| Query shape | Current behavior |
|---|---|
| First declared PK column, unsalted | `DistinctPrefixFilter` used |
| First declared PK column, salted | `DistinctPrefixFilter` used; client merges across salt buckets/regions |
| Later declared PK column with every predecessor fixed by equality | `DistinctPrefixFilter` used |
| Later declared PK column with a predecessor using multi-valued `IN` | Skip scan over input keys, but no `DistinctPrefixFilter` |
| Unrestricted later declared PK column | Full scan and unordered aggregation; no `DistinctPrefixFilter` |

The live plans also demonstrate that Phoenix already has the unordered server aggregation and client merge needed for final logical deduplication. The proposed implementation must enable physical prefix skipping independently of `groupBy.isOrderPreserving()` while retaining that unordered logical aggregation path.

## Current behavior

`BaseResultIterators` installs `DistinctPrefixFilter` only when conditions including the following are satisfied:

```java
cols > 0
    && keyOnlyFilter
    && !plan.getStatement().getHint().hasHint(HintNode.Hint.RANGE_SCAN)
    && cols < plan.getTableRef().getTable().getRowKeySchema().getFieldCount()
    && groupBy.isOrderPreserving()
    && (context.getAggregationManager().isEmpty() || groupBy.isUngroupedAggregate())
```

For an unrestricted `DISTINCT ORGANIZATION_ID` over:

```text
(P1, P2, ORGANIZATION_ID, EVENT_ID)
```

`OrderPreservingTracker` correctly determines that grouping by `ORGANIZATION_ID` is not order-preserving. The same organization may occur in noncontiguous row-key ranges under different `P1/P2` values.

Phoenix therefore uses unordered server aggregation and scans all underlying rows. It cannot use the existing prefix filter because the logical grouping key is not a leading row-key prefix.

### Equality constraints do not solve the unrestricted query

`OrderPreservingTracker` permits gaps before a grouping column only when each skipped PK position is constant. `ScanRanges.hasEqualityConstraint(int)` recognizes a single point range:

```java
return range.size() == 1 && range.get(0).isSingleKey();
```

Broadening this to treat a multi-valued `IN` as a constant would not solve the no-`WHERE` use case and could incorrectly imply global ordering. This proposal should not change that behavior.

## Proposed execution

For:

```text
PK (_SALT, P1, P2, ORGANIZATION_ID, TRAILING_KEY...)
```

and:

```sql
SELECT DISTINCT ORGANIZATION_ID FROM T;
```

use this pipeline:

```text
HBase scan
  -> DistinctPrefixFilter through ORGANIZATION_ID
       one representative per
       (_SALT, P1, P2, ORGANIZATION_ID) physical prefix
  -> existing unordered server GROUP BY ORGANIZATION_ID
       one representative per organization per region
  -> existing client merge/final aggregation
       one organization globally
```

The optimization separates two concepts:

1. **Physical skip prefix**: every physical row-key field through the selected PK column.
2. **Logical distinct key**: only the SQL `DISTINCT` expression.

Servers cannot generally emit one row per organization globally. The same organization can occur in noncontiguous ranges under different salt, `P1`, or `P2` values. Intermediate duplicates are expected and must be removed by logical aggregation.

### Cost model

```text
all table rows
    -> distinct physical prefixes through ORGANIZATION_ID
    -> globally distinct ORGANIZATION_ID values
```

The expected row-processing reduction is approximately:

```text
total rows / distinct physical prefixes through ORGANIZATION_ID
```

It is not `total rows / distinct organizations`.

The optimization helps when many trailing rows share each physical prefix. It offers little benefit when there is only one row per such prefix and may add seek overhead.

## Recommended initial eligibility

Keep the first implementation deliberately narrow:

- `SELECT DISTINCT <single expression>`.
- The expression resolves directly to one `RowKeyColumnExpression`.
- The selected column belongs to the physical row key.
- At least one physical PK field follows the selected column.
- One or more user-declared PK fields precede it; otherwise the existing optimization applies.
- Key-only projection.
- No aggregate functions beyond the internal aggregation implementing `DISTINCT`.
- No residual predicates in the initial implementation.
- No functions, casts, arithmetic, or row-value constructors around the selected column.
- No joins, unions, or complex projected subqueries in the initial implementation.
- Support salted and unsalted base tables.
- Initially exclude local indexes, view-index layouts, and uncovered-index complications unless explicitly implemented and tested.

Do not change `GroupBy.isOrderPreserving()`. The logical grouping remains unordered.

## Initial rollout and query hints

The first implementation will be opt-in because Phoenix does not currently have statistics that estimate the number of trailing rows per physical prefix. Prefix seeks can regress a table that has approximately one row per prefix.

Add two query hints:

```sql
/*+ LOOSE_DISTINCT_PREFIX */
/*+ NO_LOOSE_DISTINCT_PREFIX */
```

Initial behavior:

| Hints | Behavior |
|---|---|
| No loose-prefix hint | Preserve the current plan |
| `LOOSE_DISTINCT_PREFIX` | Install the filter only if all semantic eligibility checks pass |
| `NO_LOOSE_DISTINCT_PREFIX` | Preserve the current plan |
| `RANGE_SCAN` | Preserve the current plan |
| Both positive and negative hints | The negative hint wins |

Example opt-in query:

```sql
SELECT /*+ LOOSE_DISTINCT_PREFIX */ DISTINCT P3
FROM T;
```

The positive hint requests a physical access optimization; it never overrides correctness restrictions. An ineligible query falls back to the current plan. When verbose explain-hint reporting is available, Phoenix should disclose that the hint was ignored and why.

After production performance validation, a follow-up may make the optimization automatic while retaining:

- `LOOSE_DISTINCT_PREFIX` as an explicit request for semantically eligible queries;
- `NO_LOOSE_DISTINCT_PREFIX` as a stable opt-out;
- `RANGE_SCAN` as an additional, broader opt-out.

## Why residual predicates should initially be excluded

The physical prefix filter selects the first row under a prefix and seeks past its trailing rows. This is unsafe when a residual predicate can vary within that prefix:

```sql
SELECT DISTINCT ORGANIZATION_ID
FROM T
WHERE VALUE_COLUMN = 'x';
```

The first physical row might fail the predicate while a later row under the same prefix matches. Depending on filter ordering would make correctness fragile. The initial implementation should reject such queries.

A later enhancement could admit predicates proven constant over the physical skip prefix.

## Implementation outline

### 1. Introduce hints and separate loose-prefix eligibility

Add `LOOSE_DISTINCT_PREFIX` and `NO_LOOSE_DISTINCT_PREFIX` to `HintNode.Hint`.

Add a planner/helper decision independent of `GroupBy.isOrderPreserving()`. For the initial rollout it runs the loose-prefix path only when `LOOSE_DISTINCT_PREFIX` is present, neither negative hint nor `RANGE_SCAN` is present, and the query satisfies every semantic eligibility condition. It should carry the selected column's physical row-key position.

A dedicated immutable descriptor would avoid overloading ordered-grouping metadata, for example:

```text
LooseDistinctPrefixInfo
  physicalPrefixLength
  logicalGroupExpression
```

### 2. Compute the physical prefix length

Install:

```java
new DistinctPrefixFilter(rowKeySchema, physicalPrefixLength, ecf, ecq)
```

where the prefix ends immediately after the selected physical row-key field.

Examples:

```text
Physical key: (P1, P2, ORG, EVENT)
Physical prefix: (P1, P2, ORG)
prefixLength: 3
```

```text
Physical key: (_SALT, P1, P2, ORG, EVENT)
Physical prefix: (_SALT, P1, P2, ORG)
prefixLength: 4
```

Phoenix must derive this from row-key metadata. It must not assume that a declared PK ordinal equals the physical `RowKeySchema` position because physical layouts may include salt, tenant, view-index, or local-index fields.

### 3. Reuse unordered logical aggregation

The query must continue serializing:

```text
UNORDERED_GROUP_BY_EXPRESSIONS
```

for the logical `ORGANIZATION_ID` group. Do not include `P1` and `P2` in the logical group key; they exist only to define the safe server seek prefix.

The existing `UnorderedGroupByRegionScanner`, followed by client merge/final grouping, should provide the required logical deduplication. A new client hash-distinct operator should not be necessary for the initial implementation.

### 4. Explain-plan output

Distinguish physical loose-prefix skipping from logical distinctness. Possible output:

```text
SERVER LOOSE DISTINCT PREFIX FILTER THROUGH [ORGANIZATION_ID]
SERVER AGGREGATE INTO DISTINCT ROWS BY [ORGANIZATION_ID]
CLIENT MERGE SORT
```

Avoid wording that claims the filter itself returns only one row per organization globally.

`DistinctPrefixFilter` may need a prefix-length getter or additional explain metadata.

## Likely files

### Expected changes

- `phoenix-core-client/src/main/java/org/apache/phoenix/parse/HintNode.java`
  - Add the opt-in and opt-out hints.
- `phoenix-core-client/src/main/java/org/apache/phoenix/iterate/BaseResultIterators.java`
  - Add loose-prefix eligibility branch.
  - Install `DistinctPrefixFilter` while logical grouping remains unordered.
- `phoenix-core-client/src/main/java/org/apache/phoenix/compile/GroupByCompiler.java`, or a new planner utility
  - Identify the single plain row-key group expression and its physical position.
- `phoenix-core-client/src/main/java/org/apache/phoenix/filter/DistinctPrefixFilter.java`
  - Seeking algorithm likely remains unchanged.
  - Possibly expose metadata for explain/debugging.
- `phoenix-core-client/src/main/java/org/apache/phoenix/iterate/ExplainTable.java`
  - Explain the loose physical-prefix filter separately from logical aggregation.
- `phoenix-core/src/it/java/org/apache/phoenix/end2end/DistinctPrefixFilterIT.java`
  - Add salted and unsalted non-leading-PK integration coverage.
- `phoenix-core/src/test/java/org/apache/phoenix/filter/DistinctPrefixFilterTest.java`
  - Add relevant physical-prefix and boundary cases if filter metadata or behavior changes.

### Expected to remain semantically unchanged

- `OrderPreservingTracker.java`: its current non-order-preserving classification is correct.
- `ScanRanges.java`: do not broaden equality constraints as part of this work.
- `AggregatePlan.java`: existing unordered server aggregation and client final merge should be sufficient, though minor plumbing or assertions may be needed.
- `GroupedAggregateRegionObserver.java`: should continue selecting `UnorderedGroupByRegionScanner`.

## Jira draft

### Title

Optimize unrestricted `DISTINCT` on a non-leading primary-key column using loose physical-prefix scans

### Description

Phoenix efficiently executes `DISTINCT` when the selected PK expressions form a leading logical row-key prefix. This includes salted tables where the selected column is the first declared PK column: the hidden salt byte is already included in the physical prefix and results are merged across salt buckets.

Phoenix does not apply this optimization when the selected PK column is preceded by unconstrained user-declared PK columns. For example:

```text
PK (P1, P2, ORGANIZATION_ID, EVENT_ID)
```

with:

```sql
SELECT DISTINCT ORGANIZATION_ID FROM T;
```

The logical organization groups are not contiguous, but all rows sharing the wider physical prefix `(P1, P2, ORGANIZATION_ID)` are contiguous. Phoenix can use `DistinctPrefixFilter` to return one representative per such physical prefix, then use its existing unordered server aggregation and client final aggregation to deduplicate by only `ORGANIZATION_ID`.

For salted tables, the physical prefix includes the salt field:

```text
(_SALT, P1, P2, ORGANIZATION_ID)
```

The optimization must not classify the logical grouping as order-preserving and must not claim one server-filter result per organization globally.

### Acceptance criteria

1. An unsalted table with PK `(P1, P2, ORGANIZATION_ID, TRAILING_KEY)` uses the loose-prefix filter for unrestricted `SELECT DISTINCT ORGANIZATION_ID`.
2. The equivalent salted table uses a physical prefix including salt and returns identical logical results.
3. The first declared PK column on a salted table continues using the existing optimization; this feature is not required for that already-supported case.
4. Repeated organizations under different `P1/P2` values are returned exactly once to the caller.
5. Multiple trailing rows under one physical prefix produce one representative before logical aggregation.
6. `GroupBy.isOrderPreserving()` remains false for the new unrestricted non-leading-PK shape.
7. Server aggregation groups by only the selected SQL expression.
8. Results are correct across region boundaries, including a physical prefix split between regions.
9. Residual-predicate queries are not optimized initially.
10. Functions, casts, arithmetic, and row-value expressions are not optimized initially.
11. Selecting the complete physical key does not use the filter because no trailing key portion can be skipped.
12. Existing leading-prefix behavior is unchanged.
13. The initial rollout requires `/*+ LOOSE_DISTINCT_PREFIX */`; an unhinted query retains the current plan.
14. `/*+ NO_LOOSE_DISTINCT_PREFIX */` and `/*+ RANGE_SCAN */` disable the optimization, with negative hints winning conflicts.
15. A positive hint never bypasses semantic eligibility checks.
16. Explain output distinguishes physical loose-prefix skipping from logical aggregation.
17. Fixed-width, variable-width, nullable where legal, ASC, and DESC row-key fields are covered as supported by `DistinctPrefixFilter`.
18. No incorrect server or client `LIMIT` pushdown is introduced.

## Test plan

Create salted and unsalted tables with:

```text
(P1, P2, ORGANIZATION_ID, EVENT_ID)
```

Populate:

- many `EVENT_ID` rows under one physical prefix;
- the same organization under multiple `P1/P2` combinations;
- multiple organizations under one leading-key combination;
- fixed- and variable-width PK fields;
- descending fields;
- rows spanning region boundaries.

Test and compare with `/*+ RANGE_SCAN */`:

```sql
SELECT DISTINCT ORGANIZATION_ID FROM T;
SELECT COUNT(*) FROM (SELECT DISTINCT ORGANIZATION_ID FROM T);
SELECT COUNT(DISTINCT ORGANIZATION_ID) FROM T;
SELECT DISTINCT ORGANIZATION_ID FROM T ORDER BY ORGANIZATION_ID;
SELECT DISTINCT ORGANIZATION_ID FROM T LIMIT ?;
```

Negative plan tests should include:

```sql
SELECT DISTINCT ORGANIZATION_ID FROM T WHERE VALUE_COLUMN = ?;
SELECT DISTINCT UPPER(ORGANIZATION_ID) FROM T;
SELECT DISTINCT CAST(ORGANIZATION_ID AS VARCHAR) FROM T;
SELECT DISTINCT P2, ORGANIZATION_ID FROM T;
SELECT DISTINCT EVENT_ID FROM T;
```

Validate:

- SQL result correctness;
- filter installation and physical prefix length;
- rows emitted after the physical filter;
- region-server groups emitted;
- final client result count;
- behavior across region boundaries and reverse scans;
- explain-plan wording.

## Performance validation

Measure at least:

- source table rows;
- physical-prefix representatives emitted;
- logical groups emitted per region;
- final distinct organizations;
- RPC bytes;
- region-server CPU;
- client memory;
- wall-clock duration.

Cover:

1. High trailing-key duplication, where a large benefit is expected.
2. One row per physical prefix, where little benefit is expected.
3. Many leading-prefix combinations per organization.
4. Salted tables with many regions.
5. Large final organization cardinality.

Phoenix guidepost statistics do not directly provide distinct-prefix cardinality through an arbitrary PK position. The initial rollout therefore requires `/*+ LOOSE_DISTINCT_PREFIX */` and supports `/*+ NO_LOOSE_DISTINCT_PREFIX */` as an explicit opt-out. A later enhancement can add a cost model based on prefix-cardinality estimates and enable automatic selection.

## Historical Jira search

A local search of 8,108 Phoenix Jira tickets and 55,092 comments found no exact prior proposal combining:

```text
non-leading PK DISTINCT
  + wider physical prefix skip
  + narrower logical deduplication
```

Closest precedents:

- [PHOENIX-258](https://issues.apache.org/jira/browse/PHOENIX-258): foundational skip scan for `DISTINCT` on leading row-key columns; fixed in 4.8.0.
- [PHOENIX-2797](https://issues.apache.org/jira/browse/PHOENIX-2797): duplicate of PHOENIX-258; explicitly describes a true compound-key prefix.
- [PHOENIX-2965](https://issues.apache.org/jira/browse/PHOENIX-2965): closest conceptual precedent; combines physical-prefix skipping with distinct aggregators, but the query supplies the complete prefix and does not synthesize missing leading PK columns for standalone `DISTINCT pkN`; fixed in 4.8.0.
- [PHOENIX-3005](https://issues.apache.org/jira/browse/PHOENIX-3005): enables the optimization through an index where the selected column becomes leading; fixed in 4.8.0.
- [PHOENIX-2758](https://issues.apache.org/jira/browse/PHOENIX-2758): ordered grouping on later PK columns when preceding columns are fixed by equality constraints; fixed in 4.8.0.
- [PHOENIX-2344](https://issues.apache.org/jira/browse/PHOENIX-2344): open partial stream/hash aggregation proposal without a loose physical-prefix filter.
- [PHOENIX-2700](https://issues.apache.org/jira/browse/PHOENIX-2700): open server duplicate-detection proposal requiring a leading PK key.
- [PHOENIX-2988](https://issues.apache.org/jira/browse/PHOENIX-2988): related aggregate rewrite after prefix uniqueness is established, still assuming an order-preserving prefix.

## Out of scope

- Treating multi-valued `IN` lists as equality constraints.
- Cartesian expansion of finite domains for preceding PK columns.
- Arbitrary residual predicates.
- Expressions or multi-column `DISTINCT` in the initial implementation.
- Globally coordinated server-side deduplication.
- A new client hash-distinct or spill implementation.
- Claiming one filter result per organization globally.
- HGrate changes.

## Phased implementation plan

Each phase ends with focused tests, a diff review, and a separate commit before the next phase begins. Only PHOENIX-8148 files are included in these commits.

### Phase 1: hint contract and design documentation

Implementation:

- Add `LOOSE_DISTINCT_PREFIX` and `NO_LOOSE_DISTINCT_PREFIX` to `HintNode.Hint`.
- Define precedence: `NO_LOOSE_DISTINCT_PREFIX` and `RANGE_SCAN` override `LOOSE_DISTINCT_PREFIX`.
- Do not change query-plan behavior yet.

Tests:

- Hint parsing and preservation.
- Multiple-hint parsing.
- Positive/negative combinations.
- Unknown hints remain ignored.

Commit:

```text
PHOENIX-8148 Add hints for loose distinct-prefix scans
```

This commit includes this design document.

### Phase 2: safe unsalted implementation

Implementation:

- Add a separate loose-prefix eligibility helper or descriptor carrying the physical prefix length and logical group expression.
- Require the positive hint and reject either negative hint.
- Restrict eligibility to one direct non-leading `RowKeyColumnExpression`, with at least one trailing PK field, a key-only base-table scan, and no residual predicate or unsupported query/table shape.
- Install the existing `DistinctPrefixFilter` using the physical prefix through the selected column.
- Keep logical grouping unordered and reuse existing server/client aggregation.
- Do not inherit the ordered path's `PageFilter` pushdown.
- Add distinct explain output for the loose physical-prefix filter.

Tests:

- Correctness for an unsalted `PK (P1, P2, P3, P4)` table with repeated `P4` rows and repeated `P3` values under different `P1/P2` prefixes.
- Explain-plan and unordered-grouping assertions.
- Negative coverage for unhinted queries, both opt-outs, conflicting hints, last-PK selection, expressions, multiple selected columns, value columns, residual predicates, trailing-PK predicates, and index plans.

Commit:

```text
PHOENIX-8148 Support hinted loose distinct-prefix scans
```

### Phase 3: salted physical-prefix support

Implementation:

- Derive and validate the salted physical prefix, for example `(_SALT, P1, P2, P3)`.
- Do not assume a declared PK ordinal always equals its physical schema position.
- Preserve existing salted leading-PK behavior.

Tests:

- Salted positive query across several buckets.
- Repeated logical values across buckets and multiple trailing rows per prefix.
- Explain-plan and unordered-aggregation assertions.
- Existing ordered `DISTINCT P1`, last-PK negative coverage, and result comparison with `RANGE_SCAN`.

Commit:

```text
PHOENIX-8148 Support salted loose distinct-prefix scans
```

### Phase 4: row-key and distributed correctness

Implementation:

- Make only changes required by the broader correctness tests; do not broaden query eligibility by default.

Tests:

- Fixed- and variable-width PK fields.
- ASC and DESC key fields.
- Reverse scans where applicable.
- Region boundaries, including a physical prefix split across regions.
- Duplicate logical values emitted by multiple regions.
- `ORDER BY`, `LIMIT`, and `OFFSET` correctness with no unsafe ordered-limit pushdown.
- A subquery that counts the distinct result.

`COUNT(DISTINCT P3)` remains a follow-up unless it naturally satisfies the same strict path without additional planner work.

Commit:

```text
PHOENIX-8148 Add distributed correctness coverage for loose distinct scans
```

### Phase 5: performance validation and final documentation

Implementation and validation:

- Use existing scan metrics where available to compare source rows, physical-prefix representatives, and final logical values.
- Cover many, two, and one trailing row per physical prefix, plus many leading-prefix combinations for the same logical value.
- Compare results and work against `RANGE_SCAN`.
- Avoid brittle wall-clock test assertions.
- Record measured behavior and final limitations here.

Automatic selection remains out of scope unless measurements justify it and the Jira scope is explicitly changed.

Commit:

```text
PHOENIX-8148 Document and validate loose distinct scan performance
```

### Per-phase completion checks

Before each commit:

1. Run formatting and checkstyle for touched modules.
2. Run focused unit tests.
3. Run the relevant integration tests where feasible.
4. Review the complete phase diff.
5. Commit only PHOENIX-8148 files.
6. Record the commit and test results before starting the next phase.

## Rough estimate

- Planner and eligibility: 3–5 engineering days.
- Explain and metadata plumbing: 1–2 days.
- Unit and integration tests: 3–5 days.
- Correctness and performance validation: 3–5 days.

Approximate total: **2–3 engineering weeks**, excluding release qualification and production benchmarking.

The main risk is enabling the filter when a predicate or expression can vary among trailing rows within one physical prefix. The restricted initial scope keeps that correctness risk manageable.
