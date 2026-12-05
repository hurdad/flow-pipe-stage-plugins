"""All-Arrow-types data for the e2e scenarios a07 (local) and a08 (S3).

`gen` writes one Parquet file per Arrow type (one column, nulls and edge
values in every column) with pyarrow. run.sh then pushes the files through
flow_runtime: Parquet -> Parquet, Parquet -> ORC -> Parquet and
Parquet -> CSV -> Parquet, one chain per type, and `check` compares every
final column with the original and prints a type x format matrix:

  exact           same type, same values
  as <type>       values preserved, stored as another type (documented
                  conversion of the format)
  no output       the stage refused the type (logged error, no file)
  EMPTY           a file without rows: the sink failed after writing the
                  header and only logged it (job exit 0)
  as string (text) a temporal column the CSV reader did not infer back
  DIFFERS         a file was written but the values changed: silent
                  corruption, reported as a bug
  not in input    Parquet itself cannot hold the type, so it cannot be fed
                  to the flows

EXPECTED below is the matrix observed with Arrow 26.0.1; `check` fails on
any cell that differs from it, so a change in a stage's behaviour (fixed or
regressed) shows up as a test failure naming type and format.
"""

import datetime
import decimal
import json
import math
import os
import sys

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.fs as pafs
import pyarrow.orc as paorc
import pyarrow.parquet as pq

D = decimal.Decimal


def _ts(*args):
    return datetime.datetime(*args)


def _columns():
    """name -> (type, python values or a callable building the array)."""
    i8, i16, i32, i64 = 2**7, 2**15, 2**31, 2**63
    cols = {
        "null": (pa.null(), [None, None, None, None]),
        "bool": (pa.bool_(), [True, False, None, True]),
        "int8": (pa.int8(), [-i8, i8 - 1, None, 0]),
        "int16": (pa.int16(), [-i16, i16 - 1, None, 0]),
        "int32": (pa.int32(), [-i32, i32 - 1, None, 0]),
        "int64": (pa.int64(), [-i64, i64 - 1, None, 0]),
        "uint8": (pa.uint8(), [0, 2**8 - 1, None, 1]),
        "uint16": (pa.uint16(), [0, 2**16 - 1, None, 1]),
        "uint32": (pa.uint32(), [0, 2**32 - 1, None, 1]),
        "uint64": (pa.uint64(), [0, 2**64 - 1, None, 1]),
        "float16": (pa.float16(), lambda: pc.cast(pa.array([1.5, -65504.0, None, float("inf")], pa.float32()), pa.float16())),
        "float32": (pa.float32(), [float("nan"), float("inf"), None, -float("inf")]),
        "float64": (pa.float64(), [float("nan"), -float("inf"), None, 1.7976931348623157e308]),
        "decimal32": (pa.decimal32(7, 2), [D("-99999.99"), D("12345.67"), None, D("0.00")]),
        "decimal64": (pa.decimal64(15, 3), [D("-999999999999.999"), D("1.500"), None, D("0.000")]),
        "decimal128": (pa.decimal128(38, 10), [D("-9999999999999999999999999999.9999999999"), D("3.1415926535"), None, D("0E-10")]),
        "decimal256": (pa.decimal256(76, 20), [D("-" + "9" * 56 + "." + "9" * 20), D("2.71828182845904523536"), None, D("0E-20")]),
        "string": (pa.string(), ["", "ünïcödé ✓", None, 'comma, "quote"\nnewline']),
        "large_string": (pa.large_string(), ["", "ünïcödé ✓", None, "x" * 100]),
        "string_view": (pa.string_view(), ["", "a string longer than twelve bytes", None, "short"]),
        "binary": (pa.binary(), [b"", b"\x00\xff\x10", None, b"bytes"]),
        "large_binary": (pa.large_binary(), [b"", b"\x00\xff", None, b"large"]),
        "binary_view": (pa.binary_view(), [b"", b"\x00binary view longer than 12", None, b"bv"]),
        "fixed_size_binary": (pa.binary(4), [b"\x00\x01\x02\x03", b"abcd", None, b"\xff\xff\xff\xff"]),
        "date32": (pa.date32(), [datetime.date(1900, 1, 1), datetime.date(9999, 12, 31), None, datetime.date(1970, 1, 1)]),
        "date64": (pa.date64(), [datetime.date(1900, 1, 1), datetime.date(2262, 4, 11), None, datetime.date(1970, 1, 1)]),
        "time32_s": (pa.time32("s"), [datetime.time(0, 0, 0), datetime.time(23, 59, 59), None, datetime.time(12, 0, 1)]),
        "time32_ms": (pa.time32("ms"), [datetime.time(0, 0), datetime.time(23, 59, 59, 999000), None, datetime.time(1, 2, 3, 4000)]),
        "time64_us": (pa.time64("us"), [datetime.time(0, 0), datetime.time(23, 59, 59, 999999), None, datetime.time(1, 2, 3, 4)]),
        "time64_ns": (pa.time64("ns"), lambda: pa.array([0, 86399999999999, None, 1], pa.time64("ns"))),
        "timestamp_s": (pa.timestamp("s"), [_ts(1900, 1, 1), _ts(9999, 12, 31, 23, 59, 59), None, _ts(1970, 1, 1)]),
        "timestamp_ms": (pa.timestamp("ms"), [_ts(1900, 1, 1, 0, 0, 0, 1000), _ts(9999, 12, 31), None, _ts(2026, 1, 2, 3, 4, 5)]),
        "timestamp_us": (pa.timestamp("us"), [_ts(1900, 1, 1, 0, 0, 0, 1), _ts(9999, 12, 31), None, _ts(2026, 1, 2, 3, 4, 5, 6)]),
        "timestamp_ns": (pa.timestamp("ns"), lambda: pa.array([-2208988800000000001, 9223372036854775807, None, 0], pa.timestamp("ns"))),
        "timestamp_s_utc": (pa.timestamp("s", tz="UTC"), lambda: pa.array([-2208988800, 253402300799, None, 0], pa.timestamp("s", tz="UTC"))),
        "timestamp_ms_tz": (pa.timestamp("ms", tz="+05:30"), lambda: pa.array([-2208988800000, 1767225600000, None, 0], pa.timestamp("ms", tz="+05:30"))),
        "timestamp_us_utc": (pa.timestamp("us", tz="UTC"), lambda: pa.array([-1, 1767225600000001, None, 0], pa.timestamp("us", tz="UTC"))),
        "timestamp_ns_tz": (pa.timestamp("ns", tz="-08:00"), lambda: pa.array([-1, 1767225600000000001, None, 0], pa.timestamp("ns", tz="-08:00"))),
        "duration_s": (pa.duration("s"), lambda: pa.array([-(2**62), 2**62, None, 0], pa.duration("s"))),
        "duration_ms": (pa.duration("ms"), lambda: pa.array([-1, 86400000, None, 0], pa.duration("ms"))),
        "duration_us": (pa.duration("us"), lambda: pa.array([-1, 1, None, 0], pa.duration("us"))),
        "duration_ns": (pa.duration("ns"), lambda: pa.array([-1, 2**63 - 1, None, 0], pa.duration("ns"))),
        "interval_month_day_nano": (pa.month_day_nano_interval(), [pa.MonthDayNano([1, -2, 3]), pa.MonthDayNano([0, 0, 0]), None, pa.MonthDayNano([-12, 31, 10**9])]),
        "list": (pa.list_(pa.int32()), [[1, None, 3], [], None, [2**31 - 1]]),
        "large_list": (pa.large_list(pa.string()), [["a", None], [], None, ["ü"]]),
        "list_view": (pa.list_view(pa.int32()), lambda: pa.array([[1, 2], [], None, [3]], pa.list_view(pa.int32()))),
        "fixed_size_list": (pa.list_(pa.float64(), 2), [[1.0, None], [float("inf"), -0.5], None, [0.0, 0.0]]),
        "struct": (pa.struct([("a", pa.int32()), ("b", pa.struct([("c", pa.string()), ("d", pa.list_(pa.int8()))]))]),
                   [{"a": 1, "b": {"c": "x", "d": [1]}}, {"a": None, "b": None}, None, {"a": -1, "b": {"c": None, "d": []}}]),
        "map": (pa.map_(pa.string(), pa.int32()), [[("k", 1), ("ü", None)], [], None, [("z", -1)]]),
        "dictionary": (pa.dictionary(pa.int32(), pa.string()), lambda: pa.array(["red", "green", None, "red"]).dictionary_encode()),
        "run_end_encoded": (pa.run_end_encoded(pa.int32(), pa.string()),
                            lambda: pa.RunEndEncodedArray.from_arrays(pa.array([2, 3, 4], pa.int32()), pa.array(["aa", None, "bb"]))),
        "dense_union": (None, lambda: pa.UnionArray.from_dense(pa.array([0, 1, 0, 1], pa.int8()), pa.array([0, 0, 1, 1], pa.int32()),
                                                              [pa.array([1, None], pa.int32()), pa.array(["s", "t"])], ["i", "s"])),
        "sparse_union": (None, lambda: pa.UnionArray.from_sparse(pa.array([0, 1, 0, 1], pa.int8()),
                                                                [pa.array([1, 2, None, 4], pa.int32()), pa.array(["a", "b", "c", None])], ["i", "s"])),
    }
    # Interval types pyarrow cannot build from Python values.
    for name, typ in (("interval_month", getattr(pa.lib, "month_interval", None)), ("interval_day_time", getattr(pa.lib, "day_time_interval", None))):
        if typ is not None:
            cols[name] = (typ(), [None, None, None, None])
    return cols


def build_arrays():
    out = {}
    for name, (typ, values) in _columns().items():
        try:
            arr = values() if callable(values) else pa.array(values, typ)
        except Exception as e:  # noqa: BLE001
            print(f"[alltypes] cannot build {name}: {e}", flush=True)
            continue
        out[name] = arr
    return out


def filesystem(s3):
    if not s3:
        return pafs.LocalFileSystem(), lambda p: p
    fs = pafs.S3FileSystem(access_key="flowpipe-test", secret_key="flowpipe-test-secret",
                           endpoint_override="seaweedfs:8333", scheme="http", region="us-east-1")
    return fs, lambda p: p[len("s3://"):] if p.startswith("s3://") else p


def gen(base, s3=False):
    fs, strip = filesystem(s3)
    if not s3:
        os.makedirs(os.path.join(base, "in"), exist_ok=True)
        os.chmod(os.path.join(base, "in"), 0o777)
    written, skipped = [], {}
    for name, arr in build_arrays().items():
        path = f"{base}/in/{name}.parquet"
        try:
            # store_schema (default): Arrow types round-trip where Parquet can.
            with fs.open_output_stream(strip(path)) as f:
                # A non-null "row" column next to the type: a lone column of
                # nulls would be all-empty CSV lines, which the CSV reader
                # skips.
                pq.write_table(pa.table({"row": pa.array(range(len(arr)), pa.int64()), name: arr}), f)
            written.append(name)
        except Exception as e:  # noqa: BLE001
            skipped[name] = str(e).splitlines()[0][:120]
    with open(f"/data/{os.path.basename(base.rstrip('/'))}-alltypes.json", "w") as f:
        json.dump({"written": written, "skipped": skipped}, f)
    print(f"[alltypes] {len(written)} per-type Parquet files under {base}/in; "
          f"Parquet cannot hold: {sorted(skipped)}", flush=True)


SOURCE = {"parquet": "parquet_arrow_source", "orc": "orc_arrow_source", "csv": "csv_arrow_source"}
SINK = {"parquet": "parquet_arrow_sink", "orc": "orc_arrow_sink", "csv": "csv_arrow_sink"}


def _s3_common():
    return {"filesystem": "FILE_SYSTEM_S3", "filesystem_options": {"s3": {
        "region": "us-east-1", "endpoint_override": "seaweedfs:8333", "scheme": "http",
        "credentials_kind": "S3_CREDENTIALS_KIND_EXPLICIT", "access_key": "flowpipe-test",
        "secret_key": "flowpipe-test-secret"}}}


def flow(base, src_fmt, src_dir, sink_fmt, sink_dir, out, names=None):
    """A job flow with one source -> sink chain per type present in src_dir."""
    s3 = base.startswith("s3://")
    fs, strip = filesystem(s3)
    if not s3:
        os.makedirs(f"{base}/{sink_dir}", exist_ok=True)
        os.chmod(f"{base}/{sink_dir}", 0o777)
    infos = fs.get_file_info(pafs.FileSelector(strip(f"{base}/{src_dir}"), allow_not_found=True))
    present = sorted(os.path.basename(i.path).rsplit(".", 1)[0] for i in infos if i.size)
    if names:
        present = [n for n in present if n in names]
    common = _s3_common() if s3 else {"filesystem": "FILE_SYSTEM_LOCAL"}
    queues, stages = [], []
    for n in present:
        queues.append({"name": f"q_{n}", "capacity": 4})
        stages.append({"name": f"src_{n}", "type": SOURCE[src_fmt], "threads": 1, "output_queue": f"q_{n}",
                       "config": {"path": f"{base}/{src_dir}/{n}.{src_fmt}", "common": common}})
        stages.append({"name": f"sink_{n}", "type": SINK[sink_fmt], "threads": 1, "input_queue": f"q_{n}",
                       "config": {"path": f"{base}/{sink_dir}/{n}.{sink_fmt}", "common": common}})
    doc = {"name": f"alltypes-{src_fmt}-{sink_fmt}", "execution": {"mode": "EXECUTION_MODE_JOB"},
           "queues": queues, "stages": stages}
    with open(out, "w") as f:
        json.dump(doc, f, indent=1)
    print(" ".join(present))


# Observed with Arrow 26.0.1 in the plugin image (Ubuntu 26.04 with tzdata;
# without it ORC cannot write any timestamp and the CSV writer cannot render
# the zone "UTC"). ORC "no output" for timestamp[s|ms|us]: Arrow's ORC reader
# always returns timestamp[ns], so the 9999-12-31 edge value is out of range
# and orc_arrow_source fails the read. Formats:
#   parquet: Parquet -> Parquet
#   orc:     Parquet -> ORC -> Parquet
#   csv:     Parquet -> CSV -> Parquet (types inferred by the CSV reader)
EXPECTED = {
    "null": {"parquet": "exact", "orc": "no output", "csv": "exact"},
    "bool": {"parquet": "exact", "orc": "exact", "csv": "exact"},
    "int8": {"parquet": "exact", "orc": "exact", "csv": "as int64"},
    "int16": {"parquet": "exact", "orc": "exact", "csv": "as int64"},
    "int32": {"parquet": "exact", "orc": "exact", "csv": "as int64"},
    "int64": {"parquet": "exact", "orc": "exact", "csv": "exact"},
    "uint8": {"parquet": "exact", "orc": "no output", "csv": "as int64"},
    "uint16": {"parquet": "exact", "orc": "no output", "csv": "as int64"},
    "uint32": {"parquet": "exact", "orc": "no output", "csv": "as int64"},
    "uint64": {"parquet": "exact", "orc": "no output", "csv": "as double (rounded)"},
    "float16": {"parquet": "exact", "orc": "no output", "csv": "as double"},
    "float32": {"parquet": "exact", "orc": "exact", "csv": "as double, NaN -> null"},
    "float64": {"parquet": "exact", "orc": "exact", "csv": "as double, NaN -> null"},
    "decimal32": {"parquet": "as decimal128(7, 2)", "orc": "no output", "csv": "as double"},
    "decimal64": {"parquet": "as decimal128(15, 3)", "orc": "no output", "csv": "as double"},
    "decimal128": {"parquet": "exact", "orc": "exact", "csv": "as double"},
    "decimal256": {"parquet": "exact", "orc": "no output", "csv": "as double"},
    "string": {"parquet": "exact", "orc": "exact", "csv": "as string, null -> ''"},
    "large_string": {"parquet": "as string", "orc": "as string", "csv": "as string, null -> ''"},
    "string_view": {"parquet": "as string", "orc": "no output", "csv": "no output"},
    "binary": {"parquet": "exact", "orc": "exact", "csv": "EMPTY"},
    "large_binary": {"parquet": "as binary", "orc": "as binary", "csv": "EMPTY"},
    "binary_view": {"parquet": "as binary", "orc": "no output", "csv": "no output"},
    "fixed_size_binary": {"parquet": "exact", "orc": "as binary", "csv": "EMPTY"},
    "date32": {"parquet": "exact", "orc": "exact", "csv": "exact"},
    "date64": {"parquet": "as date32[day]", "orc": "as date32[day]", "csv": "as date32[day]"},
    "time32_s": {"parquet": "as time32[ms]", "orc": "no output", "csv": "as string (text)"},
    "time32_ms": {"parquet": "exact", "orc": "no output", "csv": "as string (text)"},
    "time64_us": {"parquet": "exact", "orc": "no output", "csv": "as string (text)"},
    "time64_ns": {"parquet": "exact", "orc": "no output", "csv": "as string (text)"},
    "timestamp_s": {"parquet": "as timestamp[ms]", "orc": "no output", "csv": "as string (text)"},
    "timestamp_ms": {"parquet": "exact", "orc": "no output", "csv": "as string (text)"},
    "timestamp_us": {"parquet": "exact", "orc": "no output", "csv": "as string (text)"},
    "timestamp_ns": {"parquet": "exact", "orc": "exact", "csv": "exact"},
    "timestamp_s_utc": {"parquet": "as timestamp[ms, tz=UTC]", "orc": "no output", "csv": "as string (text)"},
    "timestamp_ms_tz": {"parquet": "as timestamp[ms, tz=UTC]", "orc": "as timestamp[ns, tz=UTC]", "csv": "as timestamp[ns, tz=UTC]"},
    "timestamp_us_utc": {"parquet": "exact", "orc": "as timestamp[ns, tz=UTC]", "csv": "as timestamp[ns, tz=UTC]"},
    "timestamp_ns_tz": {"parquet": "as timestamp[ns, tz=UTC]", "orc": "as timestamp[ns, tz=UTC]", "csv": "as timestamp[ns, tz=UTC]"},
    "duration_s": {"parquet": "as int64", "orc": "no output", "csv": "as int64"},
    "duration_ms": {"parquet": "as int64", "orc": "no output", "csv": "as int64"},
    "duration_us": {"parquet": "as int64", "orc": "no output", "csv": "as int64"},
    "duration_ns": {"parquet": "as int64", "orc": "no output", "csv": "as int64"},
    "interval_month_day_nano": {"parquet": "not in input", "orc": "not in input", "csv": "not in input"},
    "list": {"parquet": "exact", "orc": "exact", "csv": "no output"},
    "large_list": {"parquet": "as list<element: string>", "orc": "as list<element: string>", "csv": "no output"},
    "list_view": {"parquet": "as list<element: int32>", "orc": "no output", "csv": "no output"},
    "fixed_size_list": {"parquet": "as list<element: double>", "orc": "as list<element: double>", "csv": "no output"},
    "struct": {"parquet": "exact", "orc": "exact", "csv": "no output"},
    "map": {"parquet": "exact", "orc": "exact", "csv": "no output"},
    "dictionary": {"parquet": "as string", "orc": "no output", "csv": "as string, null -> ''"},
    "run_end_encoded": {"parquet": "not in input", "orc": "not in input", "csv": "not in input"},
    "dense_union": {"parquet": "not in input", "orc": "not in input", "csv": "not in input"},
    "sparse_union": {"parquet": "not in input", "orc": "not in input", "csv": "not in input"},
}


def _eq(a, b):
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a) and math.isnan(b):
        return True
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_eq(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_eq(a[k], b[k]) for k in a)
    return a == b


def _pylist(arr):
    """Python values; temporal types as their integer storage (nanosecond
    values do not all convert to datetime)."""
    t = arr.type
    if (pa.types.is_timestamp(t) or pa.types.is_duration(t) or pa.types.is_time(t)
            or pa.types.is_date(t)):
        return arr.view(pa.int64() if t.bit_width == 64 else pa.int32()).to_pylist()
    return arr.to_pylist()


def _classify(orig, got):
    if got.type == orig.type and _eq(_pylist(got), _pylist(orig)):
        return "exact", ""
    for target, source in ((orig.type, got), (got.type, orig)):
        other = orig if source is got else got
        try:
            if _eq(_pylist(pc.cast(source, target)), _pylist(other)):
                return f"as {got.type}", ""
        except Exception:  # noqa: BLE001
            pass
    try:
        if _eq(_pylist(orig), _pylist(got)):
            return f"as {got.type}", ""
    except Exception:  # noqa: BLE001
        pass
    # CSV holds text: compare the rendering (e.g. "1900-01-01" for a date).
    try:
        if _eq([None if v is None else str(v) for v in pc.cast(orig, pa.string()).to_pylist()],
               [None if v is None else str(v) for v in pc.cast(got, pa.string()).to_pylist()]):
            return f"as {got.type}", ""
    except Exception:  # noqa: BLE001
        pass
    temporal = (pa.types.is_timestamp(orig.type) or pa.types.is_time(orig.type)
                or pa.types.is_date(orig.type))
    if temporal and pa.types.is_string(got.type):
        return "as string (text)", ""
    o, g = _pylist(orig), _pylist(got)
    # Known lossy CSV behaviours, named rather than flagged as DIFFERS:
    # strings_can_be_null is off (null -> ""), "NaN" is a default null
    # spelling (NaN -> null), and integers beyond int64 are inferred as double.
    def same_except(pred):
        return len(o) == len(g) and all(_eq(x, y) or pred(x, y) for x, y in zip(o, g))
    if same_except(lambda x, y: x is None and y == ""):
        return f"as {got.type}, null -> ''", ""
    if same_except(lambda x, y: isinstance(x, float) and math.isnan(x) and y is None):
        return f"as {got.type}, NaN -> null", ""
    if pa.types.is_floating(got.type) and pa.types.is_integer(orig.type) and \
            same_except(lambda x, y: x is not None and y is not None and float(x) == y):
        return f"as {got.type} (rounded)", ""
    for i, (x, y) in enumerate(zip(o, g)):
        if not _eq(x, y):
            return "DIFFERS", f"row {i}: {x!r} -> {y!r} ({got.type})"
    return "DIFFERS", f"{len(o)} rows -> {len(g)} rows ({got.type})"


def check(base, report, results):
    """results: format=dir pairs, e.g. parquet=pq orc=orc_pq csv=csv_pq."""
    s3 = base.startswith("s3://")
    fs, strip = filesystem(s3)
    arrays = build_arrays()
    meta_path = f"/data/{os.path.basename(base.rstrip('/'))}-alltypes.json"
    with open(meta_path) as f:
        meta = json.load(f)
    fmts = [r.split("=", 1) for r in results]
    rows, details = [], []
    for name in arrays:
        row = {"type": name}
        for fmt, d in fmts:
            if name not in meta["written"]:
                row[fmt] = "not in input"
                continue
            path = strip(f"{base}/{d}/{name}.parquet")
            info = fs.get_file_info(path)
            if info.type == pafs.FileType.NotFound or not info.size:
                row[fmt] = "no output"
                continue
            try:
                with fs.open_input_file(path) as f:
                    table = pq.read_table(f)
            except Exception as e:  # noqa: BLE001
                row[fmt] = "DIFFERS"
                details.append(f"{name}/{fmt}: unreadable output: {e}")
                continue
            if table.column_names != ["row", name]:
                row[fmt] = "DIFFERS"
                details.append(f"{name}/{fmt}: columns {table.column_names}")
                continue
            if table.num_rows == 0:
                # Typically the sink wrote the header/footer, then failed on
                # the data and only logged it (the job still exits 0).
                row[fmt] = "EMPTY"
                continue
            if table.column("row").to_pylist() != list(range(len(arrays[name]))):
                row[fmt] = "DIFFERS"
                details.append(f"{name}/{fmt}: rows {table.column('row').to_pylist()}")
                continue
            status, why = _classify(arrays[name], table.column(name).combine_chunks())
            row[fmt] = status
            if why:
                details.append(f"{name}/{fmt}: {why}")
        rows.append(row)
    width = max(len(r["type"]) for r in rows)
    lines = [f"{'type':<{width}}  " + "  ".join(f"{f:<28}" for f, _ in fmts)]
    for r in rows:
        lines.append(f"{r['type']:<{width}}  " + "  ".join(f"{r[f]:<28}" for f, _ in fmts))
    text = "\n".join(lines)
    print(text)
    if details:
        print("details:\n  " + "\n  ".join(details))
    with open(report, "w") as f:
        json.dump(rows, f, indent=1)
    unexpected = []
    for r in rows:
        for f, _ in fmts:
            want = EXPECTED.get(r["type"], {}).get(f)
            if want is not None and want != r[f]:
                unexpected.append(f"{r['type']}/{f}: got {r[f]!r}, expected {want!r}")
    corrupt = [f"{r['type']}/{f}" for r in rows for f, _ in fmts if r[f] == "DIFFERS"]
    print(f"[alltypes] silently changed values (DIFFERS): {corrupt or 'none'}")
    empty = [f"{r['type']}/{f}" for r in rows for f, _ in fmts if r[f] == "EMPTY"]
    print(f"[alltypes] files without rows after a logged sink error (EMPTY): {empty or 'none'}")
    if unexpected:
        print("[alltypes] cells differing from EXPECTED:\n  " + "\n  ".join(unexpected))
        sys.exit(1)
    if not EXPECTED:
        print("[alltypes] EXPECTED is empty: matrix recorded only")
