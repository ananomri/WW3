#!/bin/bash
set -e

echo "╔══════════════════════════════════════════╗"
echo "║        WarWatch — Setup Script           ║"
echo "╚══════════════════════════════════════════╝"

# Check .env
if [ ! -f .env ]; then
    echo "⚠  .env not found. Copying from .env.example..."
    cp .env.example .env
    echo "📝 Please edit .env with your API keys, then re-run this script."
    exit 1
fi

# Create Data Lake folders
echo "📁 Creating Data Lake structure..."
mkdir -p datalake/raw/{reddit,news,gdelt}
mkdir -p datalake/processed/{reddit,news,sentiment,tension,aggregated}
echo "✅ Data Lake structure ready"

# Docker check
if ! command -v docker &> /dev/null; then
    echo "❌ Docker not found. Please install Docker Desktop."
    exit 1
fi

# Build images
echo "🐳 Building Docker images..."
docker-compose build --parallel

echo ""
echo "✅ Setup complete! Run: docker-compose up -d"
echo ""
echo "Services:"
echo "  🌐 Dashboard  → http://localhost:5000"
echo "  🔧 Airflow    → http://localhost:8080  (admin/admin)"
echo "  📊 Kafka UI   → http://localhost:8090"
echo "  🗄️  Spark UI   → http://localhost:4040"
