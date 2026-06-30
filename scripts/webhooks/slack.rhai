// Slack adapter: expects `payload`, `headers`, `raw_body` variables
// Returns a normalized map/object

let event_type = if payload.has_key("type") { payload["type"] } else { "unknown" };
let ts = headers["x-slack-request-timestamp"] ?? "";
let base = "v0:" + ts + ":" + raw_body;
let sig = headers["x-slack-signature"] ?? "";
let secret = env_var("UTCP_WEBHOOK_SECRET_SLACK");
let ok = if secret != "" && sig != "" && ts != "" { verify_hmac(secret, base, sig) } else { false };

// Optional signature verification (if secret provided via env in host app)
// Example usage (host app must inject secret into script or expose env getter):
// if !verify_hmac(secret, raw_body, headers["x-slack-signature"]) { throw "invalid signature"; }

#{
  version: "v1",
  source: "slack",
  event: event_type,
  id: headers["x-slack-request-timestamp"] ?? "",
  received_at: 0,
  content_type: headers["content-type"] ?? "",
  data: payload,
  signature_verified: ok
}
