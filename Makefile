# ═══════════════════════════════════════════════════════════
#   WarWatch — Makefile
#   Developer shortcuts for common tasks
# ═══════════════════════════════════════════════════════════

.PHONY: help up down restart logs test lint clean setup

# Default
help:
	@echo ""
	@echo "  🌍 WarWatch — Available Commands"
	@echo "  ─────────────────────────────────────────────"
	@echo "  make setup       → Install dependencies + copy .env"
	@echo "  make up          → Start all services (Docker)"
	@echo "  make down        → Stop all services"
	@echo "  make restart     → Restart all services"
	@echo "  make logs        → Tail all container logs"
	@echo "  make ingest      → Start Reddit ingestion"
	@echo "  make process     → Run Spark batch processing"
	@echo "  make test        → Run test suite"
	@echo "  make lint        → Run code linters"
	@echo "  make clean       → Remove containers + volumes"
	@echo "  make status      → Show running services"
	@echo ""

# ── Setup ─────────────────────────────────────────────────
setup:
	@echo "🔧 Setting up WarWatch..."
	cp -n .env.example .env || true
	pip install -r requirements.txt
	@echo "✅ Setup complete! Edit .env with your API keys."

# ── Docker ────────────────────────────────────────────────
up:
	@echo "🚀 Starting WarWatch stack..."
	docker-compose up -d
	@echo "✅ Services started!"
	@echo "   📊 Dashboard: http://localhost:8501"
	@echo "   🌊 Airflow:   http://localhost:8080"
	@echo "   🌐 API:       http://localhost:8000/docs"
	@echo "   📈 Grafana:   http://localhost:3000"
	@echo "   🔥 Kafka UI:  http://localhost:8082"

down:
	docker-compose down

restart:
	docker-compose restart

logs:
	docker-compose logs -f --tail=100

status:
	docker-compose ps

# ── Individual service logs ────────────────────────────────
logs-kafka:
	docker-compose logs -f kafka

logs-spark:
	docker-compose logs -f spark-master

logs-airflow:
	docker-compose logs -f airflow-scheduler

logs-api:
	docker-compose logs -f api

# ── Pipeline ──────────────────────────────────────────────
ingest:
	@echo "📡 Starting Reddit ingestion..."
	python ingestion/collectors/reddit_collector.py

ingest-news:
	@echo "📰 Fetching news articles..."
	python ingestion/collectors/news_collector.py

process:
	@echo "⚡ Running Spark batch processing..."
	python processing/spark/streaming_processor.py

# ── Database ──────────────────────────────────────────────
db-init:
	@echo "🗄️ Initializing database schema..."
	docker-compose exec postgres psql -U warwatch -d warwatch -f /docker-entrypoint-initdb.d/01_schema.sql

db-shell:
	docker-compose exec postgres psql -U warwatch -d warwatch

# ── Testing ───────────────────────────────────────────────
test:
	@echo "🧪 Running tests..."
	pytest tests/ -v --cov=. --cov-report=term-missing

test-unit:
	pytest tests/unit/ -v

test-integration:
	pytest tests/integration/ -v

# ── Code Quality ──────────────────────────────────────────
lint:
	@echo "🔍 Running linters..."
	flake8 . --max-line-length=100 --exclude=.git,__pycache__,venv
	black --check .
	isort --check-only .

format:
	@echo "✨ Formatting code..."
	black .
	isort .

# ── Cleanup ───────────────────────────────────────────────
clean:
	@echo "🧹 Cleaning up..."
	docker-compose down -v --remove-orphans
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -name "*.pyc" -delete
	rm -rf .pytest_cache .coverage coverage.xml
	@echo "✅ Cleaned!"

clean-data:
	@echo "⚠️  Removing all collected data..."
	docker volume rm warwatch_datalake_data warwatch_postgres_data 2>/dev/null || true

# ── Git ────────────────────────────────────────────────────
git-init:
	git init
	git add .
	git commit -m "🎉 Initial commit: WarWatch Data Engineering Platform"
	@echo "✅ Git repo initialized!"
	@echo "   Next: git remote add origin <your-github-url>"
	@echo "         git push -u origin main"
