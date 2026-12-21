###############################################
#
# Makefile — zigtask
#
# `make` builds, formats and tests the library; `make validate` is the
# pre-commit gate.
#
###############################################

# Source roots `make format` and `make lint` cover; set before the include.
ZIG_DIRS := src bench

# Optional include to extend the makefile targets
-include ../styleguide/Makefile.in

.DEFAULT_GOAL := all

.PHONY: all build dist targets test bench docs tag st open github clone claude clean

# ---------------------------------------------
# Configuration
# ---------------------------------------------

# The released version, read from build.zig.zon (the source of truth).
VERSION := $(shell sed -n -E 's/^[[:space:]]*\.version[[:space:]]*=[[:space:]]*"([^"]+)".*/\1/p' build.zig.zon)

# The release tag: `v` plus the version, as zigbuildx and ziggui tag theirs and
# every `?ref=vX.Y.Z` pin expects.
TAG := v$(VERSION)

# ---------------------------------------------
# Primary workflows
# ---------------------------------------------

# Build, format, and test.
all: build format test
	@echo "done"

# ---------------------------------------------
# Build
# ---------------------------------------------

# Build the static library.
build:
	zig build

# Build optimized for release.
dist:
	zig build --release=fast

# List every target Zig can build for.
targets:
	zig targets

# ---------------------------------------------
# Test
# ---------------------------------------------

# Run the unit test suite.
test:
	zig build test --summary all

# Time the queue (ReleaseFast): contention, tasks, idle passes, forgets, waits.
bench:
	zig build bench

# ---------------------------------------------
# Documentation
# ---------------------------------------------

# Build the API docs and serve them locally.
docs:
	zig build docs docs-serve

# ---------------------------------------------
# Release
# ---------------------------------------------

# Tag the build.zig.zon version as $(TAG) (e.g. v1.0.0) and push it.
tag:
	@test -n "$(VERSION)" || { echo "❌ could not read .version from build.zig.zon"; exit 1; }
	git tag -a "$(TAG)" -m "$(TAG)"
	git push
	git push --tags

# ---------------------------------------------
# Environment
# ---------------------------------------------

# Open the working copy in SourceTree.
st:
	open -a SourceTree .

# Open the project in the editor.
open:
	code .

# Open the repository on GitHub.
github:
	open "https://github.com/mlavergn/zigtask"

# Clone a fresh working copy.
clone:
	git clone git@github.com:mlavergn/zigtask.git

# Start Claude Code here.
claude:
	claude

# ---------------------------------------------
# Housekeeping
# ---------------------------------------------

# Remove every build artifact.
clean:
	rm -rf .zig-cache
	rm -rf zig-out
