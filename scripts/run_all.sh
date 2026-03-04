


echo "Step 1: Running Bronze ingestion..."
python pipelines/bronze-ingest.py --output-dir bridge/monitoring-pyspark/streams--rate 2 --duration 3

echo "Step 2: Running Silver enrichment..."
python pipelines/silver_enrichment.py

echo "Step 3: Running Gold aggregation..."
python pipelines/gold_aggregation.py


