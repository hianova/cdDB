# cdDB v5 — Hardware-Affinity DOD Columnar + WAL + CDCS Storage Engine

LEAN ?= $(shell command -v lean || echo $(HOME)/.elan/bin/lean)
LEANCHECKER ?= $(shell command -v leanchecker || echo $(HOME)/.elan/bin/leanchecker)
CARGO ?= cargo
PYTHON ?= python3

BUILD_LEAN := $(abspath build/lean)
OLEAN := $(BUILD_LEAN)/CdDB/CdDBTheory.olean

.PHONY: all build lean check test clippy oracle verify verify-all clean

all: lean build test

build:
	$(CARGO) build --release --bin cddb_cli

lean: $(OLEAN)
	@echo "[GATE leanchecker] Verifying CdDB.CdDBTheory..."
	LEAN_PATH="$(BUILD_LEAN)" $(LEANCHECKER) CdDB.CdDBTheory
	@echo "[GATE hygiene] Ensuring zero sorry / axiom / native_decide / set_option..."
	@! grep -rnE '\b(sorry|axiom|native_decide|set_option)\b' theory/lean
	@echo "[PASS] Pure-Init Lean 4 proofs verified."

$(OLEAN): theory/lean/CdDB/CdDBTheory.lean
	@mkdir -p $(BUILD_LEAN)/CdDB
	LEAN_PATH="$(BUILD_LEAN)" $(LEAN) -DwarningAsError=true -R theory/lean -o $@ $<

check:
	$(CARGO) check --no-default-features
	$(CARGO) check --no-default-features --features dualcache-ff

test: check
	$(CARGO) test --all-targets --all-features

clippy:
	$(CARGO) clippy --all-targets --all-features -- -D warnings

oracle: build
	$(PYTHON) oracles/verify_cddb_oracle.py

verify: lean test clippy oracle
	@echo "[ALL GATES PASSED] cdDB v5 verification complete."

verify-all: verify

clean:
	rm -rf build __pycache__ oracles/__pycache__
