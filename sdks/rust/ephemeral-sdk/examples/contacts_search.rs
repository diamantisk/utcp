use serde::{Deserialize, Serialize};
use serde_json::json;
use tracing_subscriber;
use utcp_ephemeral_sdk::{ClientConfigBuilder, EphemeralClient, Param, ParamType, ToolInterface};

/// Contact structure (simulated mobile contact)
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Contact {
    id: String,
    name: String,
    phone: String,
    email: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Initialize logging
    tracing_subscriber::fmt()
        .with_env_filter("info,utcp_ephemeral_sdk=debug")
        .init();

    // Simulated contact database
    let contacts = vec![
        Contact {
            id: "1".into(),
            name: "John Doe".into(),
            phone: "+1-555-0101".into(),
            email: Some("john@example.com".into()),
        },
        Contact {
            id: "2".into(),
            name: "Jane Smith".into(),
            phone: "+1-555-0102".into(),
            email: Some("jane@example.com".into()),
        },
        Contact {
            id: "3".into(),
            name: "Alice Johnson".into(),
            phone: "+1-555-0103".into(),
            email: None,
        },
        Contact {
            id: "4".into(),
            name: "Bob Brown".into(),
            phone: "+1-555-0104".into(),
            email: Some("bob@example.com".into()),
        },
    ];

    // Build client configuration
    let config = ClientConfigBuilder::new()
        .endpoint("127.0.0.1:50053")
        .session_id("mobile_session_abc")
        .jwt_token("mobile_demo_token") // In production, use real JWT
        .tool_prefix("mobile")
        .build()?;

    // Create client
    let mut client = EphemeralClient::from_config(config).await?;

    // Connect to gateway
    client.connect().await?;

    // Clone contacts for closure
    let contacts_clone = contacts.clone();

    // Register contacts search tool
    client
        .register_tool(
            "contacts.search.v1",
            ToolInterface {
                description: "Search local contacts by name or phone number".into(),
                input_params: vec![
                    Param::new("query", ParamType::String)
                        .description("Search query (name or phone)")
                        .required(),
                    Param::new("max_results", ParamType::Integer)
                        .description("Maximum number of results")
                        .default_value(json!(5)),
                ],
                output_params: vec![
                    Param::new("contacts", ParamType::Array)
                        .description("Array of matching contacts"),
                    Param::new("count", ParamType::Integer).description("Number of matches found"),
                ],
                tags: vec!["contacts".into(), "mobile".into(), "search".into()],
                ..Default::default()
            },
            move |params, _ctx| {
                let contacts = contacts_clone.clone();

                async move {
                    // Extract parameters
                    let query = params
                        .get_str("query")
                        .ok_or_else(|| {
                            utcp_ephemeral_sdk::Error::Invocation(
                                "Missing 'query' parameter".to_string(),
                            )
                        })?
                        .to_lowercase();

                    let max_results = params.get_i64("max_results").unwrap_or(5) as usize;

                    // Search contacts
                    let mut matches: Vec<Contact> = contacts
                        .into_iter()
                        .filter(|contact| {
                            contact.name.to_lowercase().contains(&query)
                                || contact.phone.contains(&query)
                                || contact
                                    .email
                                    .as_ref()
                                    .map(|e| e.to_lowercase().contains(&query))
                                    .unwrap_or(false)
                        })
                        .take(max_results)
                        .collect();

                    let count = matches.len();

                    // Sanitize for privacy (remove full phone numbers)
                    for contact in &mut matches {
                        contact.phone =
                            format!("***-***-{}", &contact.phone[contact.phone.len() - 4..]);
                    }

                    Ok(json!({
                        "contacts": matches,
                        "count": count
                    }))
                }
            },
        )
        .await?;

    println!("✓ Contacts search tool registered successfully!");
    println!("  Tool name: ephemeral.mobile.contacts.search.v1");
    println!("  Privacy: Phone numbers are sanitized");
    println!("  Waiting for invocations...");
    println!();
    println!("Example query:");
    println!("  'Find John in my contacts'");
    println!("  → Flow will invoke: ephemeral.mobile.contacts.search.v1 with query='john'");

    // Run client event loop
    client.run().await?;

    Ok(())
}
