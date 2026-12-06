import os
import uuid
import functions_framework
import google.auth
from google.auth.transport.requests import AuthorizedSession

PROJECT = os.environ.get("GCP_PROJECT", "project-df614751-5062-4d69-80f")
REGION = "asia-south1"
CLUSTER = "dt-cv-cluster"
BUCKET = "decision-tree-cv-487390663832"
MODEL = f"gs://{BUCKET}/model/mnist-decision-tree"
SCRIPT = f"gs://{BUCKET}/inference/predict.py"

@functions_framework.cloud_event
def process_file(cloud_event):
    data = cloud_event.data
    bucket = data.get("bucket", "")
    name = data.get("name", "")

    if bucket != BUCKET or not name.startswith("test-input/") or not name.endswith(".csv"):
        print(f"Ignoring object: {bucket}/{name}")
        return

    input_path = f"gs://{bucket}/{name}"
    output_path = f"gs://{BUCKET}/predictions/run-{uuid.uuid4().hex}"

    credentials, _ = google.auth.default(
        scopes=["https://www.googleapis.com/auth/cloud-platform"]
    )
    session = AuthorizedSession(credentials)

    url = (
        f"https://dataproc.googleapis.com/v1/projects/{PROJECT}"
        f"/regions/{REGION}/jobs:submit"
    )

    job = {
        "placement": {"clusterName": CLUSTER},
        "pysparkJob": {
            "mainPythonFileUri": SCRIPT,
            "args": [
                f"--model={MODEL}",
                f"--input={input_path}",
                f"--output={output_path}"
            ]
        }
    }

    response = session.post(url, json={"job": job}, timeout=60)
    print("DATAPROC API HTTP STATUS:", response.status_code)
    print("DATAPROC API ERROR DETAILS:", response.text)
    response.raise_for_status()
    print("DATAPROC INFERENCE JOB SUBMITTED:", response.json())
    print("INPUT:", input_path)
    print("PREDICTIONS OUTPUT:", output_path)
