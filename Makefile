# VortexDB — Zero-Dependency Build System
# Python 3.9+ required. No third-party packages.

PYTHON ?= python

.PHONY: run test bench verify lint deps-proof clean help

help: ## Show available commands
	@echo.
	@echo   VortexDB Build Commands:
	@echo   ========================
	@echo   make run          Start VortexDB server (RESP + Web Studio)
	@echo   make test         Run full test suite (33 tests)
	@echo   make bench        Run built-in performance benchmark
	@echo   make verify       Verify zero dependencies (AST + manifest + SHA-256)
	@echo   make lint         Run zero-dependency code linter
	@echo   make deps-proof   Generate deps-proof.txt for submission
	@echo   make clean        Remove caches and runtime data
	@echo.

run: ## Start VortexDB server on default ports (RESP:6379, HTTP:8080)
	$(PYTHON) vortexdb.py

test: ## Run automated test suite (unittest)
	$(PYTHON) -m unittest discover -s tests -v

bench: ## Run multi-threaded performance benchmark
	$(PYTHON) vortexdb.py --bench --bench-clients 20 --bench-requests 10000

verify: ## Verify zero-dependency compliance and SHA-256 checksum
	$(PYTHON) verify_build.py

lint: ## Run zero-dependency code linter
	$(PYTHON) lint_code.py

deps-proof: verify ## Generate dependency proof file for submission
	$(PYTHON) verify_build.py > deps-proof.txt 2>&1
	@echo. >> deps-proof.txt
	@echo === pip list (proving no third-party packages) === >> deps-proof.txt
	$(PYTHON) -m pip list --format=freeze >> deps-proof.txt 2>&1
	@echo. >> deps-proof.txt
	@echo === pyproject.toml manifest === >> deps-proof.txt
	@type pyproject.toml >> deps-proof.txt
	@echo [+] deps-proof.txt generated successfully.

clean: ## Remove caches and runtime data
	@if exist __pycache__ rmdir /s /q __pycache__
	@if exist tests\__pycache__ rmdir /s /q tests\__pycache__
	@if exist data\vortex.wal del data\vortex.wal
	@if exist data\vortex.rdb del data\vortex.rdb
	@echo [+] Cleaned caches and runtime data.
