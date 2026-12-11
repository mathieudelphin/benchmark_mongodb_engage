.DEFAULT_GOAL := help

PORT ?= 8085

HOST := 127.0.0.1
UVICORN := .venv/bin/uvicorn
PYTEST := .venv/bin/pytest
PID_FILE := .demo.pid
LOG_FILE := .demo.log

.PHONY: help start stop restart status logs test

help: ## Show available demo commands
	@echo ""
	@echo "Nexthink Engage / Spark Demo Commands (port $(PORT)):"
	@echo "  make start     Start the FastAPI demo server in background"
	@echo "  make stop      Stop the running FastAPI demo server"
	@echo "  make restart   Restart the FastAPI demo server"
	@echo "  make status    Check if the demo server is running"
	@echo "  make logs      Tail demo server logs ($(LOG_FILE))"
	@echo "  make test      Run the pytest validation suite"
	@echo ""

start: ## Start the FastAPI demo server in background
	@if [ -f $(PID_FILE) ] && kill -0 $$(cat $(PID_FILE)) 2>/dev/null; then \
		echo "Demo server is already running (PID $$(cat $(PID_FILE))) at http://$(HOST):$(PORT)"; \
	elif lsof -ti :$(PORT) >/dev/null 2>&1; then \
		echo "Port $(PORT) is already in use (PID $$(lsof -ti :$(PORT) | tr '\n' ' ')) — run 'make stop' or open http://$(HOST):$(PORT)"; \
	else \
		nohup $(UVICORN) web_app:app --host $(HOST) --port $(PORT) > $(LOG_FILE) 2>&1 & \
		echo $$! > $(PID_FILE); \
		sleep 1; \
		if kill -0 $$(cat $(PID_FILE)) 2>/dev/null; then \
			echo "Demo server started (PID $$(cat $(PID_FILE))) at http://$(HOST):$(PORT)"; \
		else \
			echo "Failed to start demo server. Check $(LOG_FILE):"; \
			tail -n 20 $(LOG_FILE); \
			rm -f $(PID_FILE); \
			exit 1; \
		fi; \
	fi

stop: ## Stop the FastAPI demo server
	@stopped=0; \
	if [ -f $(PID_FILE) ]; then \
		pid=$$(cat $(PID_FILE)); \
		if kill -0 $$pid 2>/dev/null; then \
			kill $$pid 2>/dev/null || true; \
			sleep 1; \
			kill -9 $$pid 2>/dev/null || true; \
			echo "Stopped demo server (PID $$pid)"; \
			stopped=1; \
		fi; \
		rm -f $(PID_FILE); \
	fi; \
	pids=$$(lsof -ti :$(PORT) 2>/dev/null || true); \
	if [ -n "$$pids" ]; then \
		echo "$$pids" | xargs kill 2>/dev/null || true; \
		sleep 1; \
		pids_left=$$(lsof -ti :$(PORT) 2>/dev/null || true); \
		if [ -n "$$pids_left" ]; then \
			echo "$$pids_left" | xargs kill -9 2>/dev/null || true; \
		fi; \
		echo "Stopped process(es) on port $(PORT) (PID $$pids)"; \
		stopped=1; \
	fi; \
	if [ $$stopped -eq 0 ]; then \
		echo "Demo server is not running."; \
	fi

restart: stop start ## Restart the FastAPI demo server

status: ## Check if the demo server is running
	@pids=$$(lsof -ti :$(PORT) 2>/dev/null || true); \
	if [ -n "$$pids" ]; then \
		echo "Demo server is RUNNING on http://$(HOST):$(PORT) (PID $$pids)"; \
	else \
		echo "Demo server is STOPPED (port $(PORT))"; \
	fi

logs: ## Tail demo server logs
	@tail -n 50 -f $(LOG_FILE)

test: ## Run demo pytest suite
	@$(PYTEST) -v tests/
