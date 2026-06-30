// Receiver script: route by `source` using env mapping and delegate to adapter.
// Fails if no adapter is configured.

let mapping = env_var("UTCP_WEBHOOK_ADAPTERS");

// Find adapter file for given source in `a=b` pairs separated by commas.
let path = adapter_script_for(source);
if path != "" { return run_adapter(path, headers, payload, raw_body, source); }
throw "no adapter for source: " + source;
