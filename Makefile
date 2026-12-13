# One command per thing you do with these demos. Run `make` for the list.
#
#   make validate       check every project in every environment, without starting Spark
#   make hybrid-demo    the one pipeline that runs end to end with no infrastructure
#   make schemas        refresh .ducta/schema/ (editor completion) after upgrading Ducta
#
# DUCTA and PYTHON can be overridden: `make validate DUCTA=/path/to/ducta`.

PROJECTS := batch detect_fraud hybrid streaming
ENVS     := dev sandbox prod
DUCTA    ?= ducta
PYTHON   ?= python3

.DEFAULT_GOAL := help
.PHONY: help validate schemas hybrid-demo clean

help:
	@sed -n 's/^#   //p' Makefile | sed -n '1,4p'

validate:
	@set -e; for p in $(PROJECTS); do for e in $(ENVS); do \
	  echo "== $$p / $$e"; (cd projects/$$p && $(DUCTA) config validate --env $$e); \
	done; done

schemas:
	@set -e; for p in $(PROJECTS); do (cd projects/$$p && $(DUCTA) config schema --out .); done

# The hybrid demo's order events are made by scripts/generate_seed_data.py, once, if missing.
projects/hybrid/seed_data/orders_events:
	cd projects/hybrid && $(PYTHON) scripts/generate_seed_data.py

hybrid-demo: projects/hybrid/seed_data/orders_events
	cd projects/hybrid && $(DUCTA) start --env dev --pipeline orders.hybrid_enrichment

clean:
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
