"""Analytics task 1: feature analysis (Pearson correlation matrix + target correlations)."""

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
from pyspark.sql import DataFrame

from spark_jobs.schema_utils import numeric_columns


def run_feature_analysis(
    df: DataFrame, numeric_cols: list[str], target: str | None = None, max_columns: int = 15, top_n: int = 10
) -> dict:
    numeric_target = target if target and target in numeric_columns(df) else None
    cols = list(dict.fromkeys(([numeric_target] if numeric_target else []) + numeric_cols))[:max_columns]
    if len(cols) < 2:
        raise ValueError("Feature analysis needs at least 2 numeric columns")
    vec = VectorAssembler(inputCols=cols, outputCol="corr_features", handleInvalid="skip").transform(
        df.select(*[df[c].cast("double").alias(c) for c in cols])
    )
    matrix = Correlation.corr(vec, "corr_features", "pearson").head()[0].toArray()

    def val(i, j):
        v = float(matrix[i][j])
        return None if v != v else round(v, 4)

    rows = [{"feature": cols[i], **{cols[j]: val(i, j) for j in range(len(cols))}} for i in range(len(cols))]
    pairs = [
        {"feature_a": cols[i], "feature_b": cols[j], "correlation": val(i, j)}
        for i in range(len(cols))
        for j in range(i + 1, len(cols))
        if val(i, j) is not None
    ]
    pairs.sort(key=lambda p: -abs(p["correlation"]))
    target_corr = None
    if numeric_target:
        t = cols.index(numeric_target)
        target_corr = sorted(
            (
                {"feature": cols[j], "correlation": val(t, j)}
                for j in range(len(cols))
                if j != t and val(t, j) is not None
            ),
            key=lambda p: -abs(p["correlation"]),
        )[:top_n]
    return {
        "method": "pearson",
        "columns": cols,
        "matrix": rows,
        "top_pairs": pairs[:top_n],
        "target_correlations": target_corr,
    }
