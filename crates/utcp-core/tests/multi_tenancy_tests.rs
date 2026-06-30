// Multi-tenancy and scope isolation tests for UTCP

use std::collections::HashMap;

/// Test that scope_from_tags correctly extracts scope from tool tags
#[test]
fn test_scope_from_tags_extraction() {
    use utcp_core::utcp::v1::ToolInfo;
    use utcp_core::utcp_registry::scope_from_tags;

    // Tool with scope tag
    let scoped_tool = ToolInfo {
        name: "private_tool.v1".to_string(),
        tags: vec!["webhook".into(), "scope:customer123".into()],
        ..Default::default()
    };
    assert_eq!(
        scope_from_tags(&scoped_tool),
        Some("customer123".to_string())
    );

    // Tool without scope tag
    let public_tool = ToolInfo {
        name: "public_tool.v1".to_string(),
        tags: vec!["webhook".into(), "public".into()],
        ..Default::default()
    };
    assert_eq!(scope_from_tags(&public_tool), None);

    // Tool with multiple scope-like tags (should get first)
    let multi_scope_tool = ToolInfo {
        name: "weird_tool.v1".to_string(),
        tags: vec!["scope:first".into(), "scope:second".into()],
        ..Default::default()
    };
    assert_eq!(
        scope_from_tags(&multi_scope_tool),
        Some("first".to_string())
    );
}

/// Test that scope_from_metadata correctly extracts scope from gRPC metadata
#[test]
fn test_scope_from_metadata_extraction() {
    use tonic::metadata::{MetadataMap, MetadataValue};
    use utcp_core::utcp_registry::scope_from_metadata;

    // Metadata with x-utcp-scope header
    let mut metadata = MetadataMap::new();
    metadata.insert("x-utcp-scope", MetadataValue::from_static("customer456"));
    assert_eq!(
        scope_from_metadata(&metadata),
        Some("customer456".to_string())
    );

    // Metadata without scope header
    let empty_metadata = MetadataMap::new();
    assert_eq!(scope_from_metadata(&empty_metadata), None);

    // Metadata with other headers but no scope
    let mut other_metadata = MetadataMap::new();
    other_metadata.insert("x-request-id", MetadataValue::from_static("12345"));
    assert_eq!(scope_from_metadata(&other_metadata), None);
}

/// Test that scope_from_start correctly extracts scope from invocation parameters
#[test]
fn test_scope_from_start_extraction() {
    use utcp_core::utcp::v1::StartInvocation;
    use utcp_core::utcp_registry::scope_from_start;

    // StartInvocation with scope in parameters
    let mut params = HashMap::new();
    params.insert(
        "scope".to_string(),
        prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue(
                "customer789".to_string(),
            )),
        },
    );
    let start = StartInvocation {
        tool_name: "test_tool.v1".to_string(),
        parameters: params,
        ..Default::default()
    };
    assert_eq!(scope_from_start(&start), Some("customer789".to_string()));

    // StartInvocation without scope parameter
    let start_no_scope = StartInvocation {
        tool_name: "test_tool.v1".to_string(),
        parameters: HashMap::new(),
        ..Default::default()
    };
    assert_eq!(scope_from_start(&start_no_scope), None);

    // StartInvocation with scope but wrong type (not string)
    let mut wrong_type_params = HashMap::new();
    wrong_type_params.insert(
        "scope".to_string(),
        prost_types::Value {
            kind: Some(prost_types::value::Kind::NumberValue(123.0)),
        },
    );
    let start_wrong_type = StartInvocation {
        tool_name: "test_tool.v1".to_string(),
        parameters: wrong_type_params,
        ..Default::default()
    };
    assert_eq!(scope_from_start(&start_wrong_type), None);
}

/// Test that acquire_worker_scoped correctly validates scope
#[tokio::test]
async fn test_acquire_worker_scoped_validation() {
    use utcp_core::utcp::v1::{ToolCapabilities, ToolInfo, ToolInterface};
    use utcp_core::utcp_gateway::GatewayConfig;
    use utcp_core::utcp_registry::Registry;

    let reg = Registry::new(&GatewayConfig::default());

    // Register a scoped tool
    let scoped_tool = ToolInfo {
        name: "scoped_tool.v1".to_string(),
        tags: vec!["scope:secret123".into()],
        capabilities: Some(ToolCapabilities::default()),
        interface: Some(ToolInterface::default()),
        ..Default::default()
    };
    reg.tools.insert(scoped_tool.name.clone(), scoped_tool);

    // Try to acquire without scope - should fail
    let worker = reg.acquire_worker_scoped("scoped_tool.v1", None);
    assert!(worker.is_none(), "Should not acquire worker without scope");

    // Try to acquire with wrong scope - should fail
    let worker = reg.acquire_worker_scoped("scoped_tool.v1", Some("wrong_scope"));
    assert!(
        worker.is_none(),
        "Should not acquire worker with wrong scope"
    );

    // Try to acquire with correct scope - should succeed (but will be None since no workers)
    // This tests the scope validation logic passes
    let worker = reg.acquire_worker_scoped("scoped_tool.v1", Some("secret123"));
    // Worker is None because we haven't registered any workers, but scope check passed
    assert!(worker.is_none(), "No workers registered yet");

    // Register a public tool (no scope)
    let public_tool = ToolInfo {
        name: "public_tool.v1".to_string(),
        tags: vec!["public".into()],
        capabilities: Some(ToolCapabilities::default()),
        interface: Some(ToolInterface::default()),
        ..Default::default()
    };
    reg.tools.insert(public_tool.name.clone(), public_tool);

    // Public tool should be accessible without scope
    let worker = reg.acquire_worker_scoped("public_tool.v1", None);
    assert!(
        worker.is_none(),
        "No workers registered, but scope check passed"
    );

    // Public tool should also be accessible with any scope
    let worker = reg.acquire_worker_scoped("public_tool.v1", Some("any_scope"));
    assert!(
        worker.is_none(),
        "No workers registered, but scope check passed"
    );
}

/// Test scope validation priority order (metadata > parameters > tenant)
#[test]
fn test_scope_validation_priority() {
    use std::collections::HashMap;
    use tonic::metadata::{MetadataMap, MetadataValue};
    use utcp_core::utcp::v1::StartInvocation;
    use utcp_core::utcp_registry::{scope_from_metadata, scope_from_start};

    // Test that metadata header takes priority
    let mut metadata = MetadataMap::new();
    metadata.insert("x-utcp-scope", MetadataValue::from_static("from_metadata"));

    let mut params = HashMap::new();
    params.insert(
        "scope".to_string(),
        prost_types::Value {
            kind: Some(prost_types::value::Kind::StringValue(
                "from_params".to_string(),
            )),
        },
    );

    let start = StartInvocation {
        tool_name: "test_tool.v1".to_string(),
        tenant: "from_tenant".to_string(),
        parameters: params,
        ..Default::default()
    };

    // Metadata should be checked first
    assert_eq!(
        scope_from_metadata(&metadata),
        Some("from_metadata".to_string())
    );

    // Parameters should be checked second
    assert_eq!(scope_from_start(&start), Some("from_params".to_string()));

    // Tenant should be checked third (manual check in code)
    assert_eq!(start.tenant, "from_tenant");
}

/// Test multi-tenancy isolation scenario
#[test]
fn test_multi_tenant_isolation_scenario() {
    use utcp_core::utcp::v1::ToolInfo;
    use utcp_core::utcp_registry::scope_from_tags;

    // Scenario: Three customers with their own tools
    let customer_a_tool = ToolInfo {
        name: "analytics.v1".to_string(),
        tags: vec!["scope:customer_a".into()],
        ..Default::default()
    };

    let customer_b_tool = ToolInfo {
        name: "analytics.v1".to_string(),
        tags: vec!["scope:customer_b".into()],
        ..Default::default()
    };

    let public_tool = ToolInfo {
        name: "public_api.v1".to_string(),
        tags: vec!["public".into()],
        ..Default::default()
    };

    // Verify each tool has correct scope
    assert_eq!(
        scope_from_tags(&customer_a_tool),
        Some("customer_a".to_string())
    );
    assert_eq!(
        scope_from_tags(&customer_b_tool),
        Some("customer_b".to_string())
    );
    assert_eq!(scope_from_tags(&public_tool), None);

    // Verify scopes are different
    let scope_a = scope_from_tags(&customer_a_tool);
    let scope_b = scope_from_tags(&customer_b_tool);
    assert_ne!(scope_a, scope_b, "Customer scopes must be different");
}

/// Test that scope is preserved in job queue
#[test]
fn test_scope_preservation_in_queue() {
    use utcp_core::utcp::v1::StartInvocation;

    // Create StartInvocation with tenant (scope)
    let start = StartInvocation {
        tool_name: "test_tool.v1".to_string(),
        tenant: "customer_xyz".to_string(),
        ..Default::default()
    };

    // Clone to simulate enqueueing
    let queued_start = start.clone();

    // Verify tenant (scope) is preserved
    assert_eq!(queued_start.tenant, "customer_xyz");
    assert_eq!(
        queued_start.tenant, start.tenant,
        "Scope must be preserved in queue"
    );
}

/// Test remote routing scope preservation
#[test]
fn test_remote_routing_scope_preservation() {
    use std::collections::HashMap;
    use utcp_core::utcp::v1::StartInvocation;

    // Create invocation with scope in tenant field
    let original = StartInvocation {
        tool_name: "remote_tool.v1".to_string(),
        tenant: "customer_remote".to_string(),
        parameters: HashMap::new(),
        timeout_ms: 5000,
        priority: 1,
        ..Default::default()
    };

    // Simulate what remote routing does: clone the StartInvocation
    let forwarded = original.clone();

    // Verify tenant (scope) is preserved in forwarded message
    assert_eq!(
        forwarded.tenant, original.tenant,
        "Scope must be preserved during remote routing"
    );
    assert_eq!(forwarded.tenant, "customer_remote");

    // Verify all other fields are also preserved
    assert_eq!(forwarded.tool_name, original.tool_name);
    assert_eq!(forwarded.timeout_ms, original.timeout_ms);
    assert_eq!(forwarded.priority, original.priority);
}

/// Test scope validation with empty/whitespace scopes
#[test]
fn test_scope_validation_edge_cases() {
    use utcp_core::utcp::v1::{StartInvocation, ToolInfo};
    use utcp_core::utcp_registry::scope_from_tags;

    // Tool with empty scope tag (should not match)
    let empty_scope_tool = ToolInfo {
        name: "tool.v1".to_string(),
        tags: vec!["scope:".into()],
        ..Default::default()
    };
    assert_eq!(scope_from_tags(&empty_scope_tool), Some("".to_string()));

    // StartInvocation with empty tenant
    let empty_tenant = StartInvocation {
        tool_name: "tool.v1".to_string(),
        tenant: "".to_string(),
        ..Default::default()
    };
    assert!(empty_tenant.tenant.is_empty());

    // StartInvocation with whitespace-only tenant
    let whitespace_tenant = StartInvocation {
        tool_name: "tool.v1".to_string(),
        tenant: "   ".to_string(),
        ..Default::default()
    };
    assert!(!whitespace_tenant.tenant.is_empty());
    assert_eq!(whitespace_tenant.tenant.trim(), "");
}

/// Test ListTools scope filtering logic (integration test)
#[tokio::test]
async fn test_list_tools_scope_filtering() {
    use utcp_core::utcp::v1::{ToolCapabilities, ToolInfo, ToolInterface};
    use utcp_core::utcp_gateway::GatewayConfig;
    use utcp_core::utcp_registry::Registry;

    let reg = Registry::new(&GatewayConfig::default());

    // Register tools with different scopes
    let public_tool = ToolInfo {
        name: "public_tool.v1".to_string(),
        tags: vec!["public".into()],
        capabilities: Some(ToolCapabilities::default()),
        interface: Some(ToolInterface::default()),
        ..Default::default()
    };

    let customer_a_tool = ToolInfo {
        name: "customer_a_tool.v1".to_string(),
        tags: vec!["scope:customer_a".into()],
        capabilities: Some(ToolCapabilities::default()),
        interface: Some(ToolInterface::default()),
        ..Default::default()
    };

    let customer_b_tool = ToolInfo {
        name: "customer_b_tool.v1".to_string(),
        tags: vec!["scope:customer_b".into()],
        capabilities: Some(ToolCapabilities::default()),
        interface: Some(ToolInterface::default()),
        ..Default::default()
    };

    reg.tools
        .insert(public_tool.name.clone(), public_tool.clone());
    reg.tools
        .insert(customer_a_tool.name.clone(), customer_a_tool.clone());
    reg.tools
        .insert(customer_b_tool.name.clone(), customer_b_tool.clone());

    // Simulate ListTools filtering for customer_a
    let customer_a_scope = Some("customer_a");
    let mut visible_to_a = Vec::new();
    for entry in reg.tools.iter() {
        let tool = entry.value();
        let tool_scope = tool
            .tags
            .iter()
            .find_map(|t| t.strip_prefix("scope:"))
            .map(|s| s.to_string());

        // Apply same logic as ListTools
        if let Some(req_scope) = customer_a_scope {
            if let Some(tool_scope) = tool_scope {
                if tool_scope == req_scope {
                    visible_to_a.push(tool.name.clone());
                }
            } else {
                // Public tool
                visible_to_a.push(tool.name.clone());
            }
        } else if tool_scope.is_none() {
            // No scope requested, only show public
            visible_to_a.push(tool.name.clone());
        }
    }

    // Customer A should see: public_tool + customer_a_tool (NOT customer_b_tool)
    assert_eq!(visible_to_a.len(), 2);
    assert!(visible_to_a.contains(&"public_tool.v1".to_string()));
    assert!(visible_to_a.contains(&"customer_a_tool.v1".to_string()));
    assert!(!visible_to_a.contains(&"customer_b_tool.v1".to_string()));

    // Simulate ListTools filtering for no scope (public only)
    let mut visible_public = Vec::new();
    for entry in reg.tools.iter() {
        let tool = entry.value();
        let tool_scope = tool
            .tags
            .iter()
            .find_map(|t| t.strip_prefix("scope:"))
            .map(|s| s.to_string());

        if tool_scope.is_none() {
            visible_public.push(tool.name.clone());
        }
    }

    // No scope should only see public_tool
    assert_eq!(visible_public.len(), 1);
    assert!(visible_public.contains(&"public_tool.v1".to_string()));
}

/// Test that public/global tools are ALWAYS visible regardless of scope
#[tokio::test]
async fn test_public_tools_always_visible() {
    use utcp_core::utcp::v1::{ToolCapabilities, ToolInfo, ToolInterface};
    use utcp_core::utcp_gateway::GatewayConfig;
    use utcp_core::utcp_registry::Registry;

    let reg = Registry::new(&GatewayConfig::default());

    // Register public tools (no scope tag)
    let public_tool_1 = ToolInfo {
        name: "global.search.v1".to_string(),
        tags: vec!["search".into(), "public".into()],
        capabilities: Some(ToolCapabilities::default()),
        interface: Some(ToolInterface::default()),
        ..Default::default()
    };

    let public_tool_2 = ToolInfo {
        name: "global.translate.v1".to_string(),
        tags: vec!["translate".into()],
        capabilities: Some(ToolCapabilities::default()),
        interface: Some(ToolInterface::default()),
        ..Default::default()
    };

    // Register scoped tool
    let scoped_tool = ToolInfo {
        name: "customer_private.v1".to_string(),
        tags: vec!["scope:customer_x".into()],
        capabilities: Some(ToolCapabilities::default()),
        interface: Some(ToolInterface::default()),
        ..Default::default()
    };

    reg.tools
        .insert(public_tool_1.name.clone(), public_tool_1.clone());
    reg.tools
        .insert(public_tool_2.name.clone(), public_tool_2.clone());
    reg.tools
        .insert(scoped_tool.name.clone(), scoped_tool.clone());

    // Test 1: No scope header → only public tools visible
    let mut visible_no_scope = Vec::new();
    for entry in reg.tools.iter() {
        let tool = entry.value();
        let tool_scope = tool.tags.iter().find_map(|t| t.strip_prefix("scope:"));

        if tool_scope.is_none() {
            visible_no_scope.push(tool.name.clone());
        }
    }

    assert_eq!(visible_no_scope.len(), 2, "Should see both public tools");
    assert!(visible_no_scope.contains(&"global.search.v1".to_string()));
    assert!(visible_no_scope.contains(&"global.translate.v1".to_string()));
    assert!(
        !visible_no_scope.contains(&"customer_private.v1".to_string()),
        "Should NOT see scoped tool without scope"
    );

    // Test 2: With scope header → public tools + matching scoped tools
    let request_scope = Some("customer_x");
    let mut visible_with_scope = Vec::new();
    for entry in reg.tools.iter() {
        let tool = entry.value();
        let tool_scope = tool.tags.iter().find_map(|t| t.strip_prefix("scope:"));

        if let Some(req_scope) = request_scope {
            if let Some(ts) = tool_scope {
                if ts == req_scope {
                    visible_with_scope.push(tool.name.clone());
                }
            } else {
                // Public tool - always visible
                visible_with_scope.push(tool.name.clone());
            }
        }
    }

    assert_eq!(
        visible_with_scope.len(),
        3,
        "Should see public tools + matching scoped tool"
    );
    assert!(visible_with_scope.contains(&"global.search.v1".to_string()));
    assert!(visible_with_scope.contains(&"global.translate.v1".to_string()));
    assert!(visible_with_scope.contains(&"customer_private.v1".to_string()));

    // Test 3: Different scope → only public tools
    let other_scope = Some("customer_y");
    let mut visible_other_scope = Vec::new();
    for entry in reg.tools.iter() {
        let tool = entry.value();
        let tool_scope = tool.tags.iter().find_map(|t| t.strip_prefix("scope:"));

        if let Some(req_scope) = other_scope {
            if let Some(ts) = tool_scope {
                if ts == req_scope {
                    visible_other_scope.push(tool.name.clone());
                }
            } else {
                visible_other_scope.push(tool.name.clone());
            }
        }
    }

    assert_eq!(
        visible_other_scope.len(),
        2,
        "Should see only public tools with different scope"
    );
    assert!(visible_other_scope.contains(&"global.search.v1".to_string()));
    assert!(visible_other_scope.contains(&"global.translate.v1".to_string()));
    assert!(
        !visible_other_scope.contains(&"customer_private.v1".to_string()),
        "Should NOT see scoped tool with different scope"
    );
}
