import argparse
import json
from pyspark.sql import SparkSession
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

parser = argparse.ArgumentParser()
parser.add_argument("--train", required=True)
parser.add_argument("--test", required=True)
parser.add_argument("--model", required=True)
args = parser.parse_args()

spark = SparkSession.builder.appName("MNIST-DecisionTree-CrossValidator").getOrCreate()

print("Loading MNIST LibSVM datasets...")
training = spark.read.format("libsvm").load(args.train).cache()
test = spark.read.format("libsvm").load(args.test).cache()

print("Training rows:", training.count())
print("Test rows:", test.count())

indexer = StringIndexer(
    inputCol="label", outputCol="indexedLabel", handleInvalid="keep"
)
dt = DecisionTreeClassifier(
    labelCol="indexedLabel",
    featuresCol="features",
    seed=42
)
pipeline = Pipeline(stages=[indexer, dt])

evaluator = MulticlassClassificationEvaluator(
    labelCol="indexedLabel",
    predictionCol="prediction",
    metricName="weightedPrecision"
)

param_grid = (
    ParamGridBuilder()
    .addGrid(dt.maxDepth, [4, 6, 8])
    .addGrid(dt.maxBins, [16, 32])
    .build()
)

print("Starting 2-fold CrossValidator...")
cv = CrossValidator(
    estimator=pipeline,
    estimatorParamMaps=param_grid,
    evaluator=evaluator,
    numFolds=2,
    parallelism=2,
    seed=42
)
cv_model = cv.fit(training)

best_pipeline = cv_model.bestModel
best_tree = best_pipeline.stages[-1]
best_depth = best_tree.getMaxDepth()
best_bins = best_tree.getMaxBins()

print("BEST PARAMETERS:", json.dumps({
    "maxDepth": best_depth,
    "maxBins": best_bins
}))
print("CV average metrics:", cv_model.avgMetrics)

print("Retraining final pipeline on the complete training dataset...")
final_dt = DecisionTreeClassifier(
    labelCol="indexedLabel",
    featuresCol="features",
    maxDepth=best_depth,
    maxBins=best_bins,
    seed=42
)
final_pipeline = Pipeline(stages=[indexer, final_dt])
final_model = final_pipeline.fit(training)

predictions = final_model.transform(test)
score = evaluator.evaluate(predictions)
print("FINAL TEST WEIGHTED PRECISION / ACCURACY:", score)

print("Saving final model to:", args.model)
final_model.write().overwrite().save(args.model)

print("TRAINING COMPLETE")
spark.stop()
