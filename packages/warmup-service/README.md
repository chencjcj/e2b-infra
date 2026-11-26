# Warmup Service

`warmup-service` maintains pre-created sandbox pools to reduce cold-start latency.

## Pool isolation model

- Every pool is scoped by `apiKey + templateID`.
- Requests without an API key are rejected for all pool operations.
- Sandbox ready/status operations are ownership-checked against the sandbox `api_key`.
- Global (non-API-key) pool population is disabled.

This keeps warmup pool behavior strictly tenant-isolated by API key.
