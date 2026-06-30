// GitHub adapter: expects `payload`, `headers`, `raw_body`

let event = headers["x-github-event"] ?? "unknown";
let delivery_id = headers["x-github-delivery"] ?? "";
let sig256 = headers["x-hub-signature-256"] ?? ""; // preferred
let secret = env_var("UTCP_WEBHOOK_SECRET_GITHUB");
let ok = if secret != "" && sig256 != "" { verify_hmac(secret, raw_body, sig256) } else { false };

#{
  version: "v1",
  source: "github",
  event: event,
  id: delivery_id,
  received_at: 0,
  content_type: headers["content-type"] ?? "",
  data: payload,
  signature_verified: ok
}
