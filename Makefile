.PHONY: quickstart demo server install test check

quickstart: demo ## Build and run the live zero-fork cross-ADE handoff demo

demo: ## Run end-to-end cross-ADE handoff demo (Claude Code -> Shadow Git -> ajmap-server -> Repo B)
	./quickstart --demo

server: ## Start the reference ajmap-server on 127.0.0.1:8787
	./quickstart --serve

install: ## Install ajmapd and ajmap-server binaries into ~/.cargo/bin
	./quickstart --install

test: ## Run full Rust workspace unit + E2E integration tests
	cargo test --workspace

check: ## Run Rust clippy with warnings as errors
	cargo clippy --workspace --all-targets -- -D warnings
