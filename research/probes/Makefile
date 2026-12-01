RUSTC ?= rustc
RUSTFLAGS = --edition 2024 -C opt-level=3 -C target-cpu=native -D warnings

BUILD_DIR = ../build

BIN_COW   = $(BUILD_DIR)/01_cow_directory_probe
JSON_COW  = $(BUILD_DIR)/01_cow_directory.json

BIN_CRC   = $(BUILD_DIR)/02_crc32_and_codec_probe
JSON_CRC  = $(BUILD_DIR)/02_crc32_and_codec.json

BIN_QUERY  = $(BUILD_DIR)/03_query_hotpath_probe
JSON_QUERY = $(BUILD_DIR)/03_query_hotpath.json

BIN_WAL   = $(BUILD_DIR)/04_wal_double_write_probe
JSON_WAL  = $(BUILD_DIR)/04_wal_double_write.json

BIN_SIMD  = $(BUILD_DIR)/05_simd_agg_and_filter_probe
JSON_SIMD = $(BUILD_DIR)/05_simd_agg_and_filter.json

.PHONY: all run-cow run-crc run-query run-wal run-simd run-all clean

all: $(BIN_COW) $(BIN_CRC) $(BIN_QUERY) $(BIN_WAL) $(BIN_SIMD)

$(BIN_COW): 01_cow_directory_probe.rs Makefile
	@mkdir -p $(BUILD_DIR)
	$(RUSTC) $(RUSTFLAGS) $< -o $@

$(BIN_CRC): 02_crc32_and_codec_probe.rs Makefile
	@mkdir -p $(BUILD_DIR)
	$(RUSTC) $(RUSTFLAGS) $< -o $@

$(BIN_QUERY): 03_query_hotpath_probe.rs Makefile
	@mkdir -p $(BUILD_DIR)
	$(RUSTC) $(RUSTFLAGS) $< -o $@

$(BIN_WAL): 04_wal_double_write_probe.rs Makefile
	@mkdir -p $(BUILD_DIR)
	$(RUSTC) $(RUSTFLAGS) $< -o $@

$(BIN_SIMD): 05_simd_agg_and_filter_probe.rs Makefile
	@mkdir -p $(BUILD_DIR)
	$(RUSTC) $(RUSTFLAGS) $< -o $@

run-cow: $(BIN_COW)
	$(BIN_COW) --json $(JSON_COW)

run-crc: $(BIN_CRC)
	$(BIN_CRC) --json $(JSON_CRC)

run-query: $(BIN_QUERY)
	$(BIN_QUERY) --json $(JSON_QUERY)

run-wal: $(BIN_WAL)
	$(BIN_WAL) --json $(JSON_WAL)

run-simd: $(BIN_SIMD)
	$(BIN_SIMD) --json $(JSON_SIMD)

run-all: run-cow run-crc run-query run-wal run-simd

clean:
	rm -rf $(BUILD_DIR)
