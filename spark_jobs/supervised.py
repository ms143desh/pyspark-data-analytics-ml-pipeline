"""Supervised learning task: automatic regression or classification with MLlib pipelines."""

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator,
    RegressionEvaluator,
)
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark_jobs.features import FeatureSet
from spark_jobs.schema_utils import NUMERIC_TYPES

LABEL = "__label"


def infer_problem_type(df: DataFrame, target: str, max_classes: int = 10) -> str:
    dtype = df.schema[target].dataType
    if not isinstance(dtype, NUMERIC_TYPES) or isinstance(dtype, T.BooleanType):
        return "classification"
    distinct = df.select(target).distinct().limit(max_classes + 1).count()
    is_integral = isinstance(dtype, T.ByteType | T.ShortType | T.IntegerType | T.LongType)
    return "classification" if distinct <= max_classes and (is_integral or distinct <= 2) else "regression"


def _prepare_label(df: DataFrame, target: str, problem: str) -> tuple[DataFrame, list[str] | None]:
    if problem == "regression":
        return df.withColumn(LABEL, F.col(target).cast("double")), None
    indexer = StringIndexer(inputCol=target, outputCol=LABEL, handleInvalid="skip", stringOrderType="alphabetAsc")
    model = indexer.fit(df.withColumn(target, F.col(target).cast("string")))
    return model.transform(df.withColumn(target, F.col(target).cast("string"))), list(model.labels)


def _feature_stages(features: FeatureSet):
    indexed = [f"{c}__idx" for c in features.categorical]
    encoded = [f"{c}__ohe" for c in features.categorical]
    indexers = [
        StringIndexer(inputCol=c, outputCol=i, handleInvalid="keep")
        for c, i in zip(features.categorical, indexed, strict=True)
    ]
    encoder = [OneHotEncoder(inputCols=indexed, outputCols=encoded, handleInvalid="keep")] if indexed else []
    tree_assembler = VectorAssembler(
        inputCols=features.numeric + indexed, outputCol="tree_features", handleInvalid="skip"
    )
    linear_assembler = VectorAssembler(
        inputCols=features.numeric + encoded, outputCol="linear_raw", handleInvalid="skip"
    )
    scaler = StandardScaler(inputCol="linear_raw", outputCol="linear_features", withMean=False, withStd=True)
    return indexers + encoder + [tree_assembler, linear_assembler, scaler], features.numeric + indexed


def run_supervised(
    df: DataFrame,
    target: str,
    features: FeatureSet,
    problem: str | None = None,
    max_train_rows: int = 1_000_000,
    num_trees: int = 30,
    max_depth: int = 8,
    seed: int = 42,
    model_path: str | None = None,
) -> dict:
    if not features.all:
        raise ValueError("No usable feature columns for supervised learning")
    problem = problem or infer_problem_type(df, target)
    data = df.select(*features.all, target).dropna(subset=[target])
    data, labels = _prepare_label(data, target, problem)

    total = data.count()
    if total > max_train_rows:
        data = data.sample(fraction=max_train_rows / total, seed=seed)
    train, test = data.randomSplit([0.8, 0.2], seed=seed)

    stages, tree_inputs = _feature_stages(features)
    if problem == "regression":
        models = {
            "random_forest": RandomForestRegressor(
                featuresCol="tree_features",
                labelCol=LABEL,
                numTrees=num_trees,
                maxDepth=max_depth,
                seed=seed,
                maxBins=64,
            ),
            "linear_regression": LinearRegression(
                featuresCol="linear_features", labelCol=LABEL, maxIter=50, regParam=0.01
            ),
        }
    else:
        models = {
            "random_forest": RandomForestClassifier(
                featuresCol="tree_features",
                labelCol=LABEL,
                numTrees=num_trees,
                maxDepth=max_depth,
                seed=seed,
                maxBins=64,
            ),
            "logistic_regression": LogisticRegression(
                featuresCol="linear_features", labelCol=LABEL, maxIter=50, regParam=0.01
            ),
        }

    results: dict[str, dict] = {}
    fitted = {}
    for name, estimator in models.items():
        prefix = f"{name}_"
        estimator.setPredictionCol(f"{prefix}prediction")
        if problem == "classification":
            estimator.setProbabilityCol(f"{prefix}probability").setRawPredictionCol(f"{prefix}raw")
        model = Pipeline(stages=[*stages, estimator]).fit(train)
        fitted[name] = model
        predictions = model.transform(test).cache()
        results[name] = _evaluate(predictions, problem, f"{prefix}prediction", f"{prefix}raw", labels)
        predictions.unpersist()

    primary = "random_forest"
    metric_key = "r2" if problem == "regression" else "f1"
    best = max(results, key=lambda m: results[m].get(metric_key) or float("-inf"))

    rf_model = fitted[primary].stages[-1]
    importances = sorted(
        (
            {"feature": name.replace("__idx", ""), "importance": round(float(v), 6)}
            for name, v in zip(tree_inputs, rf_model.featureImportances.toArray(), strict=False)
        ),
        key=lambda x: -x["importance"],
    )

    sample = (
        fitted[best]
        .transform(test)
        .select(*features.all[:6], F.col(target).alias("actual"), F.col(f"{best}_prediction").alias("predicted"))
        .limit(100)
    )
    if labels:
        mapping = F.create_map(*[x for i, lab in enumerate(labels) for x in (F.lit(float(i)), F.lit(lab))])
        sample = sample.withColumn("predicted", mapping[F.col("predicted")])
    sample_rows = [r.asDict() for r in sample.collect()]

    if model_path:
        fitted[best].write().overwrite().save(model_path)

    return {
        "problem_type": problem,
        "target": target,
        "features": features.all,
        "train_rows": train.count(),
        "test_rows": test.count(),
        "class_labels": labels,
        "models": results,
        "best_model": best,
        "feature_importance": importances,
        "predictions_sample": sample_rows,
        "model_path": model_path,
    }


def _evaluate(predictions: DataFrame, problem: str, pred_col: str, raw_col: str, labels) -> dict:
    if problem == "regression":
        ev = RegressionEvaluator(labelCol=LABEL, predictionCol=pred_col)
        return {m: round(ev.setMetricName(m).evaluate(predictions), 4) for m in ("rmse", "mae", "r2")}
    ev = MulticlassClassificationEvaluator(labelCol=LABEL, predictionCol=pred_col)
    metrics = {
        m: round(ev.setMetricName(m).evaluate(predictions), 4)
        for m in ("accuracy", "f1", "weightedPrecision", "weightedRecall")
    }
    if labels and len(labels) == 2:
        auc = BinaryClassificationEvaluator(labelCol=LABEL, rawPredictionCol=raw_col, metricName="areaUnderROC")
        metrics["auc"] = round(auc.evaluate(predictions), 4)
    return metrics
