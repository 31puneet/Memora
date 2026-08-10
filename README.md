# Memora

> Event-Sourced Durable Execution for AI Agents

A high-performance, hybrid Rust/Python durable execution layer and event-sourcing engine built specifically for multi-step AI agents.

Powered by a compiled Rust core engine connected via [PyO3](https://pyo3.rs) bindings, Memora intercepts non-deterministic LLM generations and external tool executions, writing each state transition to an append-only event log. It enables deterministic replay, crash recovery without token re-generation, and long-running execution suspension (e.g., human-in-the-loop approvals) through an ergonomic Python SDK.
