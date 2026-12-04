PYTHON ?= python3

.PHONY: check test

check:
	$(PYTHON) -m compileall -q src tests

test: check
	PYTHONPATH=src $(PYTHON) -m unittest discover -s tests -v

