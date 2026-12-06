cd ~/Big-Data-Assignment/assignment_decision_tree_crossvalidator

cat > README.md <<'EOF'
# Decision Tree Classification with CrossValidator on GCP

## 1. Project Overview

This project implements a machine learning pipeline using PySpark and
Spark MLlib to classify handwritten digits from the MNIST dataset.

A Decision Tree classifier is trained and optimized using
CrossValidator. The trained model is saved in Google Cloud Storage.
A Google Cloud Function automatically triggers an inference job on
Google Cloud Dataproc whenever a test CSV file is uploaded to the
configured Cloud Storage location.

**All model training and inference are executed on Google Cloud Platform.**

## 2. Objectives

- Build a Decision Tree classification model using PySpark.
- Perform hyperparameter tuning using Spark ML CrossValidator.
- Identify the best Decision Tree parameters.
- Retrain the final model using the selected parameters.
- Evaluate the trained model using test data.
- Save the trained model in Google Cloud Storage.
- Implement event-driven inference using Cloud Functions.
- Submit inference jobs to Dataproc automatically.
- Save prediction results back to Cloud Storage.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Application and ML implementation |
| PySpark | Distributed data processing |
| Spark MLlib | Machine learning pipeline |
| Decision Tree | Classification algorithm |
| CrossValidator | Hyperparameter tuning |
| Google Cloud Dataproc | Spark job execution |
| Google Cloud Storage | Dataset, model and prediction storage |
| Google Cloud Functions (Gen2) | Event-driven inference trigger |
| Cloud Logging | Function execution logs |
| Google Cloud Shell | GCP resource management |

## 4. Dataset

The project uses the MNIST handwritten digit dataset.

- Training records: 60,000
- Test records: 10,000
- Number of input features: 784 pixel values
- Target: handwritten digit label (0–9)

The original dataset is stored in LIBSVM format in Google Cloud Storage.
A separate 10-record CSV file is used to demonstrate event-driven inference.

## 5. Project Architecture

The implementation has two main stages.

### A. Model Training

1. Store the MNIST training and test datasets in Cloud Storage.
2. Submit the PySpark training script to Dataproc.
3. Load the training data using Spark.
4. Apply StringIndexer to the label column.
5. Create a Spark ML Pipeline containing the label transformation
   and Decision Tree classifier.
6. Configure a parameter grid for maxDepth and maxBins.
7. Run two-fold CrossValidator using weighted precision.
8. Select the best hyperparameters.
9. Retrain the final pipeline using the complete training dataset.
10. Evaluate the model on the test dataset.
11. Save the trained model to Cloud Storage.

### B. Event-Driven Inference

1. Upload a test CSV file to the test-input folder in Cloud Storage.
2. The Cloud Storage finalized event triggers the Cloud Function.
3. The Cloud Function validates the uploaded object.
4. The function submits a PySpark inference job to Dataproc.
5. The inference script loads the saved PipelineModel.
6. The uploaded CSV is transformed into Spark features.
7. The model generates predictions.
8. The prediction CSV is saved in Cloud Storage.

## 6. CrossValidator Configuration

The Decision Tree parameter grid contains six combinations:

| Parameter | Values |
|---|---|
| maxDepth | 4, 6, 8 |
| maxBins | 16, 32 |
| Number of folds | 2 |
| Evaluation metric | Weighted precision |

CrossValidator evaluates the parameter combinations and selects
the configuration with the best average validation metric.

## 7. GCP Configuration

| Configuration | Value |
|---|---|
| GCP Project ID | project-df614751-5062-4d69-80f |
| Region | asia-south1 |
| Zone | asia-south1-a |
| Dataproc cluster | dt-cv-cluster |
| Cloud Storage bucket | decision-tree-cv-487390663832 |
| Cloud Function | mnist-dt-inference |
| Function entry point | process_file |
| Runtime | Python 3.11 |

### Cloud Storage Structure

```text
gs://decision-tree-cv-487390663832/
|
|-- data/
|   |-- mnist-train
|   |-- mnist-test
|
|-- training/
|   |-- train.py
|
|-- inference/
|   |-- predict.py
|
|-- gcf/
|   |-- main.py
|   |-- requirements.txt
|
|-- model/
|   |-- mnist-decision-tree/
|
|-- test-input/
|   |-- final-success-1796570149.csv
|
|-- predictions/
|   |-- run-649fe16b29814887924c122b5e04c07a/
|
|-- logs/








