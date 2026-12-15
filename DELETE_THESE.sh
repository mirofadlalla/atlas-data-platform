#!/usr/bin/env sh
# Run from the project root AFTER copying the files from this zip over the project.
rm -rf ingestion/generators data/generated
rm -f  orchestration/dags/atlas_generate_data.py test_spark.py
