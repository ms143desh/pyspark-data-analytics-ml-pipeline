"""Unsupervised task: K-Means clustering on scaled numeric features."""

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _pipeline(features: list[str], k: int, seed: int, max_iter: int) -> Pipeline:
    return Pipeline(
        stages=[
            VectorAssembler(inputCols=features, outputCol="km_raw", handleInvalid="skip"),
            StandardScaler(inputCol="km_raw", outputCol="km_features", withMean=True, withStd=True),
            KMeans(featuresCol="km_features", predictionCol="cluster", k=k, seed=seed, maxIter=max_iter),
        ]
    )


def fit_kmeans(df: DataFrame, features: list[str], k: int = 5, seed: int = 42, max_iter: int = 20):
    """Fit + assign clusters (forces a full pass). Used directly by the benchmark."""
    model = _pipeline(features, k, seed, max_iter).fit(df)
    assigned = model.transform(df)
    return model, assigned


def elbow_analysis(
    df: DataFrame, features: list[str], k_values=range(2, 9), sample_rows: int = 50_000, seed: int = 42
) -> list[dict]:
    total = df.count()
    sample = df.sample(fraction=min(1.0, sample_rows / total), seed=seed) if total else df
    sample = sample.select(*features).cache()
    evaluator = ClusteringEvaluator(featuresCol="km_features", predictionCol="cluster")
    out = []
    for k in k_values:
        model, assigned = fit_kmeans(sample, features, k=k, seed=seed, max_iter=15)
        out.append(
            {
                "k": k,
                "silhouette": round(evaluator.evaluate(assigned), 4),
                "wssse": round(float(model.stages[-1].summary.trainingCost), 2),
            }
        )
    sample.unpersist()
    return out


def run_kmeans(
    df: DataFrame,
    features: list[str],
    k: int = 5,
    seed: int = 42,
    max_iter: int = 20,
    elbow: bool = False,
    silhouette_sample_rows: int = 500_000,
) -> dict:
    if len(features) < 2:
        raise ValueError("K-Means needs at least 2 numeric features")
    data = df.select(*features)
    model, assigned = fit_kmeans(data, features, k=k, seed=seed, max_iter=max_iter)
    assigned = assigned.cache()
    total = assigned.count()

    eval_df = (
        assigned
        if total <= silhouette_sample_rows
        else assigned.sample(fraction=silhouette_sample_rows / total, seed=seed)
    )
    silhouette = ClusteringEvaluator(featuresCol="km_features", predictionCol="cluster").evaluate(eval_df)

    sizes = [
        {"cluster": r["cluster"], "size": r["size"], "pct": round(100.0 * r["size"] / total, 2)}
        for r in assigned.groupBy("cluster").agg(F.count("*").alias("size")).orderBy("cluster").collect()
    ]
    profile = [
        {"cluster": r["cluster"], **{f: (round(r[f], 4) if r[f] is not None else None) for f in features}}
        for r in assigned.groupBy("cluster")
        .agg(*[F.avg(F.col(f)).alias(f) for f in features])
        .orderBy("cluster")
        .collect()
    ]
    kmeans_model = model.stages[-1]
    centers_scaled = [
        {"cluster": i, **{f: round(float(v), 4) for f, v in zip(features, center, strict=True)}}
        for i, center in enumerate(kmeans_model.clusterCenters())
    ]
    assigned.unpersist()
    return {
        "k": k,
        "features": features,
        "rows": total,
        "silhouette": round(silhouette, 4),
        "wssse": round(float(kmeans_model.summary.trainingCost), 2),
        "iterations": kmeans_model.summary.numIter,
        "cluster_sizes": sizes,
        "cluster_profiles": profile,
        "centers_scaled": centers_scaled,
        "elbow": elbow_analysis(df, features, seed=seed) if elbow else None,
    }
