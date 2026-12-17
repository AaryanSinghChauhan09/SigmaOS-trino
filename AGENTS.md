# SigmaOS-trino — Agent Guidelines

## Component Purpose
Trino/Presto query federation client in Rust for building federated query requests, managing catalog registrations, and tracking query execution state.

## Principles Applied
- Single Responsibility
- Error Handling
- Memory Safety
- Safe Concurrency

## Do Not
- Use unsafe code
- Hardcode credentials
- Skip error handling

## Testing
Run: cargo test

## Repository Skill

- Read `.agents/skills/sigmaos-trino-maintenance/SKILL.md` before changing code, tests, manifests, or documentation.
