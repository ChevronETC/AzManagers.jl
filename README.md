# AzManagers

| **Documentation** | **Action Statuses** |
|:---:|:---:|
| [![][docs-dev-img]][docs-dev-url] [![][docs-stable-img]][docs-stable-url] | [![][doc-build-status-img]][doc-build-status-url] [![][build-status-img]][build-status-url] [![][code-coverage-img]][code-coverage-results] |

Julia cluster manager for Azure

## Worker reconciliation

`AzManagers.prune_cluster()` checks registered workers against the Azure inventory and deregisters missing workers from this manager's scale sets. JSON-decoded `AbstractDict` metadata is supported, including `JSON.Object`; workers belonging to other managers are left untouched. Deregistration lets Julia notify pending remote calls of the worker exit so callers can apply their retry policy.

`AzManagers.scaleset_sync(; force=true)` refreshes cached capacities from Azure even when the cached provisioned and registered counts happen to agree. Forced refresh failures are logged and rethrown; the default `force=false` retains the existing conditional refresh behavior. These functions operate on the manager in the current Julia process, not on a separately running head process.

Run the lightweight metadata/pruning/capacity regressions without cloud provisioning:

```bash
julia test/test_worker_reconciliation.jl
```

[docs-dev-img]: https://img.shields.io/badge/docs-dev-blue.svg
[docs-dev-url]: https://chevronetc.github.io/AzManagers.jl/dev/

[docs-stable-img]: https://img.shields.io/badge/docs-stable-blue.svg
[docs-stable-url]: https://ChevronETC.github.io/AzManagers.jl/stable

[doc-build-status-img]: https://github.com/ChevronETC/AzManagers.jl/workflows/Documentation/badge.svg
[doc-build-status-url]: https://github.com/ChevronETC/AzManagers.jl/actions?query=workflow%3ADocumentation

[build-status-img]: https://github.com/ChevronETC/AzManagers.jl/workflows/Tests/badge.svg
[build-status-url]: https://github.com/ChevronETC/AzManagers.jl/actions?query=workflow%3A"Tests"

[code-coverage-img]: https://codecov.io/gh/ChevronETC/AzManagers.jl/branch/master/graph/badge.svg
[code-coverage-results]: https://codecov.io/gh/ChevronETC/AzManagers.jl