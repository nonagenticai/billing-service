# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed

- The router's hold-release event (`usage_extra.hold_release = 1`) and its zero-token
  non-request paid events (an overloaded provider, or a paid call its 580 s limit ended before
  anything was produced) are no longer counted as requests in `billing_cost_daily` or
  `billing_cost_actor_daily`, and no longer meet a per-request markup surcharge. They keep their
  zero tokens/cost and reservation handle, so holds are still released. Per-request surcharges
  on cost lines now use the rollup's request count; a real 0-token request still counts.
- A paid-only hold is released in full, once, by the cost event that names it, also when the
  call ended at 0 tokens. It used to stay until it expired (up to 600 s), or free only the
  tokens used. Paid-only holds are now always kept by `reservation_id`; a paid event without
  one releases nothing. Shared budgets are unchanged.
- Two flushes at the same time could deadlock on `token_usage` or
  `billing_metering_monthly_usage` when their batches named the same licences in a different
  order. One was rolled back and replayed. Both now write these rows in unique-key order.
- Two cost flushes at the same time could deadlock on `processed_cost_event_keys` when their
  batches shared event keys. The keys are now claimed in sorted order.

### Added

- Paid-only token budgets (alembic `0066`): `scope` (`shared` by default, or `paid_only`) on
  `POST /api/budget`, `/reserve`, `/topup` and `/reset`, and `budget_scope` on cost events. A
  paid-only budget belongs to one licence, sits beside its shared budget and never draws on it.
  Status answers list them in `paid_only_budgets`; the existing totals stay shared-only.
  An unknown scope is a 422, or the dead-letter reason `invalid_budget_scope` on an event.
