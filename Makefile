.PHONY: all test rust-test c-example go-test bench mutation-check clean

all:
	cargo build --release

test: rust-test c-example go-test

rust-test:
	cargo test --release

c-example: all
	$(MAKE) -C examples/c run

go-test: all
	cd go && go test ./...

bench: all
	python3 scripts/bench_compare.py --num 1000000 --out results.md

mutation-check:
	python3 scripts/fsync_mutation_check.py

clean:
	cargo clean
	$(MAKE) -C examples/c clean
