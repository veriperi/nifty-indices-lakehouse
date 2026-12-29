"""
Lightweight data quality gate run between stages. Deliberately not a full
Great Expectations setup -- a few explicit, readable assertions that fail
loudly are more defensible in an interview than a black-box framework you
can't fully explain.

Each check returns (passed: bool, message: str) instead of raising directly,
so callers can decide whether a failure should halt the pipeline or just log
a warning (e.g. a small % of nulls might be acceptable; zero rows never is).
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def check_row_count_above(df: DataFrame, minimum: int) -> tuple[bool, str]:
    count = df.count()
    passed = count >= minimum
    return passed, f"row count {count} (minimum {minimum})"


def check_no_nulls_in(df: DataFrame, columns: list[str]) -> tuple[bool, str]:
    problems = []
    for col in columns:
        null_count = df.filter(F.col(col).isNull()).count()
        if null_count > 0:
            problems.append(f"{col}: {null_count} nulls")
    passed = len(problems) == 0
    return passed, "; ".join(problems) if problems else "no nulls found"


def check_no_duplicate_keys(df: DataFrame, key_columns: list[str]) -> tuple[bool, str]:
    total = df.count()
    distinct = df.select(*key_columns).distinct().count()
    dupes = total - distinct
    passed = dupes == 0
    return passed, f"{dupes} duplicate rows on key {key_columns}"


def check_values_in_range(df: DataFrame, column: str, min_val: float, max_val: float) -> tuple[bool, str]:
    out_of_range = df.filter((F.col(column) < min_val) | (F.col(column) > max_val)).count()
    passed = out_of_range == 0
    return passed, f"{out_of_range} rows with {column} outside [{min_val}, {max_val}]"


def run_checks(df: DataFrame, checks: list[tuple], stage_name: str) -> None:
    """
    checks: list of (check_fn, args_tuple) pairs, e.g.:
        [(check_row_count_above, (df, 1000)), (check_no_nulls_in, (df, ["close"]))]
    Raises AssertionError with all failures listed if any check fails --
    fail loudly between stages rather than silently propagating bad data.
    """
    failures = []
    for check_fn, args in checks:
        passed, message = check_fn(*args)
        status = "PASS" if passed else "FAIL"
        print(f"[{stage_name}] {status} - {check_fn.__name__}: {message}")
        if not passed:
            failures.append(f"{check_fn.__name__}: {message}")

    if failures:
        raise AssertionError(f"Data quality checks failed at {stage_name}: {failures}")
