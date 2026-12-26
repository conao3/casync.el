## Makefile

all:

REPO_USER    := conao3
PACKAGE_NAME := casync
REPO_NAME    := casync.el

EMACS        ?= emacs
ELSMITH      ?= elsmith
JQ           ?= jq

SRCS         := $(filter-out %-autoloads.el,$(wildcard *.el))

##################################################

.PHONY: all help build test lint version-check check clean

all: help

help:
	$(info )
	$(info Commands)
	$(info ========)
	$(info   - make               # Show this help)
	$(info   - make build         # Compile Elisp files)
	$(info   - make test          # Compile Elisp files and test $(PACKAGE_NAME))
	$(info   - make lint          # Lint Elisp files)
	$(info   - make version-check # Check uses of functions newer than the minimum Emacs)
	$(info   - make check         # Lint, test and version-check $(PACKAGE_NAME))
	$(info )
	$(info Cleaning)
	$(info ========)
	$(info   - make clean         # Clean compiled files)
	$(info )
	$(info This Makefile requires `keg`, and `elsmith` and `jq` for version-check)
	$(info See https://github.com/$(REPO_USER)/$(REPO_NAME)#development)
	$(info )

##############################

build:
	keg build

lint:
	keg lint

test: build
	keg exec $(EMACS) -Q --batch -l ./$(PACKAGE_NAME).el -l test/$(PACKAGE_NAME)-tests.el -f cort-test-run -f ert-run-tests-batch-and-exit
	keg exec $(EMACS) -Q --batch -l ./$(PACKAGE_NAME).elc -l test/$(PACKAGE_NAME)-tests.el -f cort-test-run -f ert-run-tests-batch-and-exit

version-check:
	@status=0; for f in $(SRCS); do \
	  json=$$($(ELSMITH) check check-file --file "$$f" --output json) || exit 1; \
	  out=$$(printf '%s' "$$json" | $(JQ) -r '.Diagnostics[] | select(.Code == "emacs-version-requirement") | "\(.Line + 1):\(.Character + 1): \(.Message)"') || exit 1; \
	  if [ -n "$$out" ]; then printf '%s\n' "$$out" | sed "s|^|$$f:|"; status=1; fi; \
	done; exit $$status

check: lint test version-check

clean:
	keg clean
