# GH Events Platform

A batch (and optionally streaming) data platform built on [GH Archive](https://www.gharchive.org/),
the public record of every GitHub event since 2011.

> 🚧 Work in progress. This README becomes the portfolio front page at the end:
> architecture diagram, design decisions, results, costs and limitations.

## What it does (target)

- Ingests hourly GH Archive files with resumable, idempotent backfills
- Lands raw data immutably, then builds typed, deduplicated lakehouse tables
- Models the data into facts and dimensions (including SCD Type 2 for renamed repos and users)
- Runs on a schedule with an orchestrator, data quality checks and alerting
- Is provisioned with infrastructure as code, on a budget of a few dollars a month

## How this repo was built

This project was built as a guided learning project: each component was discussed,
designed and documented before being implemented.

- `docs/decisions/` — Architecture Decision Records: every major choice, the options
  considered and the trade-offs
- `docs/curriculum.md` — the module plan
- `LEARNING_LOG.md` — progress and lessons learned
- `AGENTS.md` — the rules the AI assistant followed (teaching, not solving)

## Architecture

_Diagram goes here after Module 3._

## Running locally

_Filled in during Module 1._

## Licence and data attribution

Data from GH Archive (www.gharchive.org), used under CC-BY-4.0.
