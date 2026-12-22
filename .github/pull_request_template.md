<!--
Thanks for contributing to Triegraph! Please fill out the checklist below and
give a clear description of your change.
-->

## Summary

<!-- What the change does and why. -->

## Type of change

- [ ] Bug fix
- [ ] New feature
- [ ] Refactor / performance
- [ ] Documentation
- [ ] Other

## Evidence

<!-- A test that failed before and passes now, or measured before/after numbers. -->

## Merge danger

<!--
Can this be rolled back by reverting the commit? Say so if it changes an
on-disk or wire format (Badger keys, the Raft log, snapshot files, protobuf
messages), or the behaviour of a running cluster during a rolling upgrade.
-->

## Checklist

- [ ] `make ci` passes (fmt-check, vet, lint, test, race, sidecar, Badger patch, drift-check)
- [ ] `make chaos` passes, if this touches replication, transactions, placement, splits, merges or moves
- [ ] Each bug fix has a test that fails without it
- [ ] Generated code is regenerated and committed (`make proto` / `make grammar`)
- [ ] Docs are updated where applicable

## Additional context

<!-- Anything else reviewers should know: design rationale, follow-ups, known limitations. -->
