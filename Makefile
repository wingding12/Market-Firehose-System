# =============================================================================
# Market Firehose System - Makefile
# =============================================================================
# Usage:
#   make help          - Show available commands
#   make dev           - Start development environment
#   make prod          - Start production environment
# =============================================================================

.PHONY: help dev prod build start stop logs clean test init demo

# Default target
help:
	@echo "╔═══════════════════════════════════════════════════════════════╗"
	@echo "║        🔥 Market Firehose System - Commands                   ║"
	@echo "╠═══════════════════════════════════════════════════════════════╣"
	@echo "║  Development:                                                 ║"
	@echo "║    make dev         Start development environment             ║"
	@echo "║    make dev-api     Start only API (hot reload)               ║"
	@echo "║    make dev-worker  Start only worker                         ║"
	@echo "║                                                               ║"
	@echo "║  Production:                                                  ║"
	@echo "║    make prod        Start production environment              ║"
	@echo "║    make prod-scale  Start with 5 workers                      ║"
	@echo "║                                                               ║"
	@echo "║  Docker:                                                      ║"
	@echo "║    make build       Build Docker images                       ║"
	@echo "║    make start       Start all services                        ║"
	@echo "║    make stop        Stop all services                         ║"
	@echo "║    make logs        View logs                                 ║"
	@echo "║    make clean       Stop and remove volumes                   ║"
	@echo "║                                                               ║"
	@echo "║  Database:                                                    ║"
	@echo "║    make init        Initialize database                       ║"
	@echo "║    make migrate     Run database migrations                   ║"
	@echo "║    make backup      Backup database                           ║"
	@echo "║                                                               ║"
	@echo "║  Testing:                                                     ║"
	@echo "║    make test        Run tests                                 ║"
	@echo "║    make demo        Run demo script                           ║"
	@echo "║    make health      Check system health                       ║"
	@echo "╚═══════════════════════════════════════════════════════════════╝"

# =============================================================================
# Development
# =============================================================================

dev: dev-deps
	@echo "Starting development environment..."
	docker-compose up -d postgres redis
	@sleep 3
	@make init
	@echo "✅ Development environment ready!"
	@echo "   API: uvicorn src.main:app --reload"
	@echo "   Worker: python -m src.queue.worker"

dev-deps:
	@echo "Starting dependencies..."
	docker-compose up -d postgres redis

dev-api:
	uvicorn src.main:app --reload --host 0.0.0.0 --port 8000

dev-worker:
	python -m src.queue.worker

# =============================================================================
# Production
# =============================================================================

prod:
	@echo "Starting production environment..."
	docker-compose -f docker-compose.prod.yml up -d
	@echo "✅ Production environment started!"
	@echo "   API: http://localhost:8000"
	@echo "   Docs: http://localhost:8000/docs"

prod-scale:
	@echo "Starting production with 5 workers..."
	docker-compose -f docker-compose.prod.yml up -d --scale worker=5

prod-nginx:
	@echo "Starting production with nginx..."
	docker-compose -f docker-compose.prod.yml --profile with-nginx up -d

# =============================================================================
# Docker Commands
# =============================================================================

build:
	@echo "Building Docker images..."
	docker-compose build --no-cache

start:
	@echo "Starting all services..."
	docker-compose up -d

stop:
	@echo "Stopping all services..."
	docker-compose down

logs:
	docker-compose logs -f

logs-api:
	docker-compose logs -f api

logs-worker:
	docker-compose logs -f worker

clean:
	@echo "Stopping and removing volumes..."
	docker-compose down -v
	docker-compose -f docker-compose.prod.yml down -v 2>/dev/null || true

# =============================================================================
# Database
# =============================================================================

init:
	@echo "Initializing database..."
	python scripts/init_db.py

migrate:
	@echo "Running migrations..."
	docker-compose exec api python scripts/init_db.py

backup:
	@echo "Backing up database..."
	@mkdir -p backups
	docker-compose exec -T postgres pg_dump -U postgres market_firehose > backups/backup_$(shell date +%Y%m%d_%H%M%S).sql
	@echo "✅ Backup saved to backups/"

restore:
	@echo "Restoring from latest backup..."
	@cat $(shell ls -t backups/*.sql | head -1) | docker-compose exec -T postgres psql -U postgres market_firehose

# =============================================================================
# Testing
# =============================================================================

test:
	@echo "Running tests..."
	pytest tests/ -v

test-cov:
	@echo "Running tests with coverage..."
	pytest tests/ -v --cov=src --cov-report=html
	@echo "Coverage report: htmlcov/index.html"

demo:
	@echo "Running demo..."
	python scripts/demo.py

# =============================================================================
# Health & Monitoring
# =============================================================================

health:
	@echo "Checking system health..."
	@curl -s http://localhost:8000/health | python -m json.tool

metrics:
	@echo "Fetching metrics..."
	@curl -s http://localhost:8000/api/v1/metrics/overview | python -m json.tool

status:
	@echo "Service status:"
	docker-compose ps

# =============================================================================
# Utilities
# =============================================================================

shell-api:
	docker-compose exec api /bin/sh

shell-db:
	docker-compose exec postgres psql -U postgres -d market_firehose

shell-redis:
	docker-compose exec redis redis-cli

lint:
	@echo "Running linters..."
	black src/ tests/
	isort src/ tests/
	mypy src/

format:
	black src/ tests/
	isort src/ tests/

install:
	pip install -r requirements.txt

requirements:
	pip freeze > requirements.txt

