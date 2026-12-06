import argparse
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from pyspark.ml.feature import VectorAssembler

parser = argparse.ArgumentParser()
parser.add_argument("--model", required=True)
parser.add_argument("--input", required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()

spark = SparkSession.builder.appName("MNIST-DecisionTree-Inference").getOrCreate()

print("Loading uploaded test CSV...")
data = spark.read.option("header", True).option("inferSchema", True).csv(args.input)

feature_cols = [f"pixel_{i}" for i in range(1, 785)]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")
prepared = assembler.transform(data)

print("Loading trained model:", args.model)
model = PipelineModel.load(args.model)

predictions = model.transform(prepared)
result = predictions.select("label", "prediction", "probability")

print("Predictions:")
result.show(10, truncate=False)

result.select("label", "prediction").write.mode("overwrite").option("header", True).csv(args.output)

print("PREDICTIONS SAVED:", args.output)
spark.stop()
