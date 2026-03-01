#!/bin/bash
# Initialize git repo and push to GitHub

echo "Initializing WarWatch git repository..."

git init
git add .
git commit -m "feat: Initial WarWatch pipeline — full Data Engineering project

- Streaming ingestion: Reddit + NewsAPI → Kafka
- Data Lake: raw JSON / processed Parquet (ELT pattern)
- PySpark jobs: clean → sentiment → tension scoring → warehouse
- PostgreSQL Data Warehouse with analytics views
- Apache Airflow DAG for daily orchestration
- Real-time Flask dashboard with Chart.js
- Full Docker Compose stack (8 services)
- GitHub Actions CI/CD pipeline"

echo ""
echo "Now create a repo on GitHub named 'warwatch', then run:"
echo "  git remote add origin https://github.com/YOUR_USERNAME/warwatch.git"
echo "  git branch -M main"
echo "  git push -u origin main"
