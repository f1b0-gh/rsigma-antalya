# rsigma-performance

The benchmark needs a reproducible conversion workload. This executable turns a request and ordered pipelines into conversion results for the performance harness.

## State and failures

The harness owns the measurement and input corpus. A conversion failure invalidates the sample. Pipeline priority affects the transformation and must be kept with the request.

[Entry point](src/main.rs)
