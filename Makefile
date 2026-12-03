# cdDB v5 — Pure C17 Hardware-Affinity DOD Columnar + WAL + CDCS Storage Engine

CC ?= cc
AR ?= ar
CFLAGS := -std=c17 -O2 -Wall -Wextra -Werror -Iinclude -I../DualCache-FF/include
LDFLAGS := -lpthread -lm

LEAN ?= $(shell command -v lean || echo $(HOME)/.elan/bin/lean)
LEANCHECKER ?= $(shell command -v leanchecker || echo $(HOME)/.elan/bin/leanchecker)
PYTHON ?= python3
AUDITOR ?= $(shell command -v auditor || echo $(HOME)/.local/bin/auditor)

BUILD_DIR := build
OBJ_DIR := $(BUILD_DIR)/obj
BUILD_LEAN := $(abspath $(BUILD_DIR)/lean)
OLEAN := $(BUILD_LEAN)/CdDB/CdDBTheory.olean

DC_LIB := ../DualCache-FF/build/libdualcache.a
LIB_SRCS := csrc/cddb_codec.c csrc/cddb_column.c csrc/cddb_query.c csrc/cddb_io.c csrc/cddb_engine.c
LIB_OBJS := $(patsubst csrc/%.c,$(OBJ_DIR)/%.o,$(LIB_SRCS))
LIB_OUT := $(BUILD_DIR)/libcddb.a
CLI_OUT := $(BUILD_DIR)/cddb_cli
TEST_OUT := $(BUILD_DIR)/cddb_tests

.PHONY: all build lean test oracle audit verify verify-all clean

all: lean build test

$(OBJ_DIR):
	@mkdir -p $(OBJ_DIR)

$(OBJ_DIR)/%.o: csrc/%.c include/cddb.h | $(OBJ_DIR)
	$(CC) $(CFLAGS) -c $< -o $@

$(LIB_OUT): $(LIB_OBJS)
	$(AR) rcs $@ $^

$(CLI_OUT): csrc/cddb_cli.c $(LIB_OUT) $(DC_LIB) include/cddb.h
	$(CC) $(CFLAGS) $< $(LIB_OUT) $(DC_LIB) $(LDFLAGS) -o $@

$(TEST_OUT): tests/cddb_tests.c $(LIB_OUT) $(DC_LIB) include/cddb.h
	$(CC) $(CFLAGS) $< $(LIB_OUT) $(DC_LIB) $(LDFLAGS) -o $@

build: $(LIB_OUT) $(CLI_OUT) $(TEST_OUT)

lean: $(OLEAN)
	@echo "[GATE leanchecker] Verifying CdDB.CdDBTheory..."
	LEAN_PATH="$(BUILD_LEAN)" $(LEANCHECKER) CdDB.CdDBTheory
	@echo "[GATE hygiene] Ensuring zero sorry / axiom / native_decide / set_option..."
	@! grep -rnE '\b(sorry|axiom|native_decide|set_option)\b' theory/lean
	@echo "[PASS] Pure-Init Lean 4 proofs verified."

$(OLEAN): theory/lean/CdDB/CdDBTheory.lean
	@mkdir -p $(BUILD_LEAN)/CdDB
	LEAN_PATH="$(BUILD_LEAN)" $(LEAN) -DwarningAsError=true -R theory/lean -o $@ $<

test: build
	./$(TEST_OUT)
	./$(CLI_OUT) selftest

oracle: build
	$(PYTHON) oracles/verify_cddb_oracle.py

audit: build
	$(AUDITOR) scan -C . --bugs

verify: lean build test oracle audit
	@echo "[ALL GATES PASSED] cdDB v5 verification complete."

verify-all: verify

clean:
	rm -rf $(BUILD_DIR) __pycache__ oracles/__pycache__
