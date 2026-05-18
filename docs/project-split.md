# Maxwell Filter Split Notes

Maxwell Filter is the token-saving half of the original Maxwell project.

It keeps the request gateway and pruning logic:

- authentication
- per-client rate limiting
- blacklist and regex rules
- entropy and repetition filters
- circuit breaker
- backend streaming proxy
- health, stats, dashboard endpoints

It intentionally excludes:

- Maxwell Units
- Compute Receipts
- settlement
- P2P provider routing
- TEE / Web3 proof flows

Those belong to Maxwell Meter.
