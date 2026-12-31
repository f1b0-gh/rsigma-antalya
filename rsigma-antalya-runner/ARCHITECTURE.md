# rsigma-antalya-runner

A Sigma detection must account for the whole input batch. The runner schedules bounded Antalya statements and checks completion before reporting results.

## State and failures

The runner binds a data source to a deployment and its rule catalog. A failed statement or incomplete input must be distinguished from an empty set of alerts.

[Entry point](src/lib.rs)
