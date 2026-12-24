.PHONY: check test bench player snapshots quick check-all

# Keep this explicit so new experiments never enter the fast path by accident.
CORE_TESTS = action_contract automatic_reads contract evidence params preview \
             resolution store_faults store_crash storage_contract conformance verdicts evaluate \
             adapter_template learn

check:
	python3 -m unittest -q $(addprefix tests.test_,$(CORE_TESTS))

test:
	python3 -m unittest discover -s tests -v

player:
	python3 -m examples.player

snapshots:
	python3 -m examples.snapshot_budget

quick:
	python3 -m examples.minimal.compare

bench: player snapshots
	python3 examples/deploy_guard/benchmark.py
	python3 -m examples.minimal.routing
	python3 -m experiments.five_arms
	python3 -I -B experiments/handoff/verify.py
	python3 -I -B experiments/agreement/verify.py
	python3 -m examples.minimal.judge
	python3 -m examples.minimal.reviewed_choice
	python3 -m examples.compact_report
	python3 -m examples.transfer_suite
	python3 -m examples.deploy_guard.interactions

check-all: test quick bench
	python3 -m task_aware.evaluate examples/minimal/read.json -- python3 -m examples.minimal.inspect_job
	python3 -m task_aware.evaluate examples/minimal/recovery.json -- python3 -m examples.minimal.export_job

.PHONY: ports
ports:
	python3 -m examples.ports.check

.PHONY: mcp-check
mcp-check:
	python3 -m examples.minimal.mcp_check
