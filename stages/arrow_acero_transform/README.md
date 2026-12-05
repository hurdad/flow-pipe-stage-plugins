# arrow_acero_transform

Runs a query plan (filter, project, aggregate, hash join against a side table, order by,
limit) over Arrow data with Apache Arrow's [Acero](https://arrow.apache.org/docs/cpp/acero.html)
engine. Input and output payloads are Arrow IPC streams, as produced and consumed by the other
Arrow stages (`parquet_arrow_source`, `parquet_arrow_sink`, ...).

## Per-payload semantics

A flow-pipe transform turns **one input payload into one output payload**, and there is no
end-of-input hook. So the stage runs its **whole plan once per input payload**:

- Each payload is read as one table (all record batches of its IPC stream) and the plan runs
  over that table alone. Aggregates, joins, sorts and limits are per payload; nothing is
  carried from one payload to the next.
- For a query over a whole dataset (TPC-H and the like), the source must send the dataset as
  **one payload**: `parquet_arrow_source` with `output_type: OUTPUT_TYPE_TABLE` (the
  default). With `OUTPUT_TYPE_RECORD_BATCH` you get one result per batch, which is right for
  row-wise steps (filter, project) but not for aggregates over the whole input.
- Give the source a `columns` list so it reads only what the query needs.
- The output is one payload per input: the result table (`output_type: OUTPUT_TYPE_TABLE`,
  default) or the result combined into a single record batch
  (`OUTPUT_TYPE_RECORD_BATCH`). An empty result is a stream with the schema and no rows.
- An empty input payload produces no output. An unreadable payload or a failing query
  (unknown column, type error, ...) throws, which fails the flow.
- `process()` may run concurrently (`threads > 1`): the parsed plan and side tables are
  shared read-only, and every payload gets its own Acero plan. Acero itself already uses
  Arrow's CPU thread pool (`use_threads`), so one stage thread is usually enough.

## Configuration

See `arrow_acero_transform.proto`. Configuration errors (bad expressions, unknown aggregate
functions, a missing side table, ...) make `configure()` fail, so a bad flow fails at
start-up with the step index and the position in the expression.

| Field | Meaning |
| --- | --- |
| `steps` | Plan steps, applied in order (see below). Required. |
| `output_type` | `OUTPUT_TYPE_TABLE` (default) or `OUTPUT_TYPE_RECORD_BATCH`. |
| `use_threads` | Run the plan on Arrow's CPU thread pool (default `true`). |
| `batch_size` | Rows per batch the input is fed to Acero in (default 65536). |

Steps (each has exactly one of):

| Step | Fields | Acero node |
| --- | --- | --- |
| `filter` | `expr`: keep rows where it is true (NULL counts as false) | `filter` |
| `project` | `columns`: list of `{name, expr}`; the output has exactly these columns, in order. `name` may be omitted for a bare column. A column may use names defined earlier in the same step (`charge` below uses `disc_price`). | `project` |
| `aggregate` | `keys`: column names to group by (none: one row over the whole input); `aggregates`: list of `{function, expr, name}`. Output: the keys, then the aggregates. Keys only: distinct rows. | `project` + `aggregate` |
| `join` | `table` (`path`, `columns`, `common`), `left_keys`, `right_keys`, `type`, `left_suffix`, `right_suffix` | `hashjoin` |
| `order_by` | `keys`: list of `{field, descending, nulls_first}` | `order_by` |
| `limit` | `count`, `offset` | `fetch` |

Aggregate functions: `sum`, `mean` / `avg`, `min`, `max`, `count` (non-null values),
`count_all` (rows, `count(*)`; no `expr`), `count_distinct` (non-null distinct values),
`product`, `stddev` / `stddev_samp`, `stddev_pop`, `variance` / `var_samp`, `var_pop`,
`approximate_median`. The aggregate `expr` can be any expression (for example
`l_extendedprice * (1 - l_discount)`); sums and means skip nulls, and a sum over no rows (or
only nulls) is NULL, as in SQL.

Joins: the current rows are the left (probe) side; the side table is the right (build) side.
The side table is a Parquet file or a directory of Parquet files, read **once, in
`configure()`**, and reused for every payload; `columns` limits what is read and kept, and
`common` selects the filesystem exactly as for the other Arrow stages (so `s3://...` works
with the same `filesystem_options`). Key columns must have the same type on both sides.
`type` is one of `JOIN_TYPE_INNER` (default), `JOIN_TYPE_LEFT_OUTER`, `JOIN_TYPE_RIGHT_OUTER`,
`JOIN_TYPE_FULL_OUTER`, `JOIN_TYPE_LEFT_SEMI`, `JOIN_TYPE_LEFT_ANTI`, `JOIN_TYPE_RIGHT_SEMI`,
`JOIN_TYPE_RIGHT_ANTI`. Inner and outer joins output the left columns then the right columns;
a name present on both sides gets `left_suffix` (default empty) / `right_suffix` (default
`_right`).

`limit` needs a defined row order: the input order (kept by `filter` and `project`) or an
`order_by` step. After an `aggregate` or `join` without a following `order_by`, `configure()`
rejects it.

## Expressions

Expressions are strings in a small SQL-like language, parsed into
`arrow::compute::Expression` when the stage is configured.

```
expr       := or
or         := and (OR and)*
and        := not (AND not)*
not        := NOT not | predicate
predicate  := sum [ (= | <> | != | < | <= | > | >=) sum
                  | IS [NOT] NULL
                  | [NOT] BETWEEN sum AND sum
                  | [NOT] IN '(' literal (',' literal)* ')'
                  | [NOT] (LIKE | ILIKE) 'pattern' ]
sum        := product (('+' | '-') product)*
product    := unary (('*' | '/') unary)*
unary      := ('-' | '+') unary | primary
primary    := integer | float | 'string' | DATE 'YYYY-MM-DD' | TRUE | FALSE | NULL
            | CASE [expr] WHEN expr THEN expr ... [ELSE expr] END
            | CAST '(' expr AS type ')'
            | function '(' [expr (',' expr)*] ')'
            | column | "quoted column" | '(' expr ')'
```

- Keywords are case-insensitive; column names are case-sensitive. A column whose name is a
  keyword (`date`, `end`, ...) or not an identifier goes in double quotes: `"end"`.
- Literals: integers are `int64`, numbers with `.` or an exponent are `double`, `'...'`
  strings are `utf8` (`''` is a quote), `DATE '1998-09-02'` is `date32`.
- Arithmetic follows Arrow's implicit casts: `int32 + int64` is `int64`, `int + double` is
  `double`, `decimal + double` is `double`. Integer `/` integer is integer division.
  Integer literals next to a `decimal` operand become decimal literals of that type (Arrow
  alone refuses `decimal_column > 2`), so `l_quantity < 24` works for decimal and double
  columns alike. An `IN` list tested against a decimal is converted the same way.
- `AND`, `OR`, `NOT` use SQL three-valued logic (`and_kleene`, `or_kleene`).
- `x BETWEEN a AND b` is `x >= a AND x <= b`.
- `x IN (...)` takes literals of one type (integers and floats mix as `double`); a NULL
  `x` gives NULL.
- `LIKE`: `'abc%'` becomes `starts_with`, `'%abc'` `ends_with`, `'%abc%'`
  `match_substring`, a pattern without wildcards equality, anything else (`_`, inner `%`)
  `match_like`. `ILIKE` ignores case.
- `CASE`: searched (`CASE WHEN cond THEN ...`) and simple (`CASE x WHEN 1 THEN ...`). A NULL
  condition counts as false; without `ELSE` the result is NULL. Branches of different
  numeric types are widened (`THEN double_expr ELSE 0` is `double`).
- `CAST(x AS type)`: `boolean`, `tinyint`/`int8`, `smallint`/`int16`, `int`/`integer`/`int32`,
  `bigint`/`int64`, `uint8`..`uint64`, `real`/`float`/`float32`, `double`/`float64`,
  `varchar`/`string`/`text`/`utf8`, `date`/`date32`, `timestamp` (microseconds),
  `decimal(p[, s])`/`numeric(p[, s])` (decimal256 above 38 digits). Casts are safe: a value
  that does not fit is an error, not a silent truncation. Arrow casts `int64` only to
  decimals with at least 19 integer digits.
- Function calls go to any Arrow scalar compute function by name (`abs`, `year`,
  `coalesce`, `utf8_lower`, ...), checked against the registry and its arity at configure
  time. Aliases: `lower`, `upper`, `length` / `char_length`, `trim`. Aggregate functions are
  not allowed in expressions; use an `aggregate` step.
- Errors name the 1-based character position: `steps[1] (filter): expr: expression 'a +'
  at position 4: unexpected end of expression`.

## TPC-H examples

Column types as written by the benchmark's TPC-H Parquet files: keys `int64`,
`l_linenumber` `int32`, quantity / extended price / discount / tax `double`, flags and
strings `utf8`, dates `date32`. The same configs are run by
`tests/arrow_acero_transform_tests.cc` against results computed with plain loops.

### Q1 (pricing summary report)

```yaml
config:
  steps:
    - filter:
        expr: "l_shipdate <= date '1998-09-02'"
    - project:
        columns:
          - expr: l_returnflag
          - expr: l_linestatus
          - expr: l_quantity
          - expr: l_extendedprice
          - expr: l_discount
          - name: disc_price
            expr: "l_extendedprice * (1 - l_discount)"
          - name: charge
            expr: "disc_price * (1 + l_tax)"
    - aggregate:
        keys: [l_returnflag, l_linestatus]
        aggregates:
          - { function: sum, expr: l_quantity, name: sum_qty }
          - { function: sum, expr: l_extendedprice, name: sum_base_price }
          - { function: sum, expr: disc_price, name: sum_disc_price }
          - { function: sum, expr: charge, name: sum_charge }
          - { function: avg, expr: l_quantity, name: avg_qty }
          - { function: avg, expr: l_extendedprice, name: avg_price }
          - { function: avg, expr: l_discount, name: avg_disc }
          - { function: count_all, name: count_order }
    - order_by:
        keys:
          - field: l_returnflag
          - field: l_linestatus
```

Source columns: `l_returnflag, l_linestatus, l_quantity, l_extendedprice, l_discount, l_tax,
l_shipdate`.

### Q6 (forecasting revenue change)

```yaml
config:
  steps:
    - filter:
        expr: "l_shipdate >= date '1994-01-01' AND l_shipdate < date '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"
    - aggregate:
        aggregates:
          - { function: sum, expr: "l_extendedprice * l_discount", name: revenue }
```

Source columns: `l_shipdate, l_discount, l_quantity, l_extendedprice`.

### Q14 (promotion effect)

```yaml
config:
  steps:
    - filter:
        expr: "l_shipdate >= date '1995-09-01' AND l_shipdate < date '1995-10-01'"
    - join:
        table:
          path: "data/tpch/part.parquet"
          columns: [p_partkey, p_type]
        left_keys: [l_partkey]
        right_keys: [p_partkey]
    - aggregate:
        aggregates:
          - function: sum
            expr: "CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END"
            name: promo_revenue_sum
          - function: sum
            expr: "l_extendedprice * (1 - l_discount)"
            name: revenue_sum
    - project:
        columns:
          - name: promo_revenue
            expr: "100.00 * promo_revenue_sum / revenue_sum"
```

Source columns: `l_partkey, l_extendedprice, l_discount, l_shipdate`. For S3, give the side
table the same `common` block as the source (`table.common`).

### A full flow

```yaml
queues:
  - name: lineitem
    capacity: 2
  - name: result
    capacity: 2

stages:
  - name: read_lineitem
    type: parquet_arrow_source
    threads: 1
    output_queue: lineitem
    config:
      path: "data/tpch/lineitem.parquet"
      output_type: OUTPUT_TYPE_TABLE
      columns: [l_shipdate, l_discount, l_quantity, l_extendedprice]

  - name: q6
    type: arrow_acero_transform
    threads: 1
    input_queue: lineitem
    output_queue: result
    config:
      steps:
        - filter:
            expr: "l_shipdate >= date '1994-01-01' AND l_shipdate < date '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"
        - aggregate:
            aggregates:
              - { function: sum, expr: "l_extendedprice * l_discount", name: revenue }

  - name: write_result
    type: parquet_arrow_sink
    threads: 1
    input_queue: result
    config:
      path: "data/q6.parquet"
```

## Limitations

- No `%` (modulo), `||`, `INTERVAL` arithmetic, subqueries or window functions.
- `IN` lists take literals only.
- Join keys must have identical types on both sides (cast them in a `project` step first);
  a mismatch fails when the payload is processed.
- Sort keys and group keys are column names; compute an expression in a `project` step
  first to sort or group by it.
- Plans are per payload (see above); there is no cross-payload state.
