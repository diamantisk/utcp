// ============================================================================
// Chat Agent Flow with Ephemeral Tools Discovery
// ============================================================================
//
// This flow demonstrates how to build a chat agent that:
// 1. Discovers ephemeral tools registered by the mobile/desktop client
// 2. Informs the LLM about available local tools
// 3. Prioritizes local data access for privacy
// 4. Falls back to server-side tools when needed
//
// Use case: Mobile chat app with access to contacts, calendar, files, etc.
// ============================================================================

// Global configuration
let ENABLE_EPHEMERAL_TOOLS = true;
let SESSION_ID = context.get("session_id");
let TENANT_ID = context.get("tenant_id");
let LLM_MODEL = "openai.chat.gpt-4o.v1";

// ============================================================================
// 1. DISCOVER AVAILABLE EPHEMERAL TOOLS
// ============================================================================

/// Discover all ephemeral tools available for this session/tenant
fn discover_ephemeral_tools(session_id, tenant_id) {
    log("info", `Discovering ephemeral tools for session=${session_id}, tenant=${tenant_id}`);

    let ephemeral_tools = [];

    // List tools with session scope filter
    if session_id != () {
        log("info", `Searching for session-scoped ephemeral tools...`);

        let session_tools = utcp.list_tools(#{
            include_tags: ["ephemeral", `scope:session:${session_id}`],
            max_results: 50,
            ranking: "ALPHABETICAL"
        });

        if session_tools != () && session_tools.results != () {
            for tool_result in session_tools.results {
                ephemeral_tools.push(tool_result.tool);
            }
        }

        log("info", `Found ${ephemeral_tools.len()} session-scoped ephemeral tools`);
    }

    // List tools with tenant scope filter
    if tenant_id != () {
        log("info", `Searching for tenant-scoped ephemeral tools...`);

        let tenant_tools = utcp.list_tools(#{
            include_tags: ["ephemeral", `scope:tenant:${tenant_id}`],
            max_results: 50,
            ranking: "ALPHABETICAL"
        });

        if tenant_tools != () && tenant_tools.results != () {
            for tool_result in tenant_tools.results {
                // Check if not already in list (session + tenant overlap)
                let already_added = false;
                for existing in ephemeral_tools {
                    if existing.name == tool_result.tool.name {
                        already_added = true;
                        break;
                    }
                }

                if !already_added {
                    ephemeral_tools.push(tool_result.tool);
                }
            }
        }

        log("info", `Found ${ephemeral_tools.len()} total ephemeral tools (session + tenant)`);
    }

    return ephemeral_tools;
}

// ============================================================================
// 2. BUILD SYSTEM PROMPT WITH EPHEMERAL TOOLS
// ============================================================================

/// Build system prompt that informs LLM about available local tools
fn build_system_prompt(ephemeral_tools) {
    let base_prompt = `You are a helpful AI assistant with access to both server-side and local device tools.

**IMPORTANT - Privacy-First Approach:**
When the user asks for personal information (contacts, calendar, files, photos, etc.), ALWAYS prefer using LOCAL TOOLS (ephemeral.*) over server-side tools. Local tools keep sensitive data on the device and provide better privacy.

**Available Tool Categories:**

`;

    // Add ephemeral tools section if any are available
    if ephemeral_tools.len() > 0 {
        base_prompt += `**📱 LOCAL DEVICE TOOLS (Privacy-Safe):**
These tools run on the user's device and access local data. Use these for:
- Contacts, calendar, photos, files
- Device settings and controls
- App-specific data (notes, tasks, etc.)

Available local tools:
`;

        for tool in ephemeral_tools {
            let tool_name = tool.name;
            let description = "No description";

            // Get description from interface
            if tool.interface != () && tool.interface.description != () {
                description = tool.interface.description;
            }

            base_prompt += `  - ${tool_name}: ${description}\n`;

            // Add use cases if available
            if tool.metadata_v2 != () && tool.metadata_v2.use_cases != () {
                base_prompt += `    Use cases: ${tool.metadata_v2.use_cases.join(", ")}\n`;
            }
        }

        base_prompt += `
**When to use local tools:**
- User asks: "Find John in my contacts" → Use ephemeral.mobile.contacts.search.v1
- User asks: "What meetings do I have tomorrow?" → Use ephemeral.mobile.calendar.events.v1
- User asks: "Show me photos from last week" → Use ephemeral.mobile.photos.recent.v1

`;
    } else {
        base_prompt += `**📱 LOCAL DEVICE TOOLS:**
No local tools are currently available. The user's device is not connected or hasn't registered any tools.

`;
    }

    base_prompt += `**🌐 SERVER-SIDE TOOLS:**
Use these for general knowledge, web searches, calculations, etc.:
- Web search (Google, Brave)
- LLM capabilities (chat, translation, summarization)
- Knowledge base queries
- External APIs

**Guidelines:**
1. **Privacy first**: Prefer local tools for personal data
2. **Ask for clarification**: If unsure which tool to use, ask the user
3. **Explain tool usage**: When using a local tool, mention that you're accessing local data
4. **Respect permissions**: If a local tool fails due to permissions, explain and suggest alternatives

Now, how can I help you today?`;

    return base_prompt;
}

// ============================================================================
// 3. CHAT AGENT LOOP WITH TOOL CALLING
// ============================================================================

/// Main chat agent loop
fn chat_agent(user_message) {
    log("info", `User message: ${user_message}`);

    // 1. Discover ephemeral tools (only once per session, cache in context)
    let ephemeral_tools = context.get("ephemeral_tools_cache");

    if ephemeral_tools == () && ENABLE_EPHEMERAL_TOOLS {
        ephemeral_tools = discover_ephemeral_tools(SESSION_ID, TENANT_ID);
        context.set("ephemeral_tools_cache", ephemeral_tools);
        log("info", `Cached ${ephemeral_tools.len()} ephemeral tools for this session`);
    }

    // 2. Build system prompt with available tools
    let system_prompt = build_system_prompt(ephemeral_tools);

    // 3. Get conversation history
    let history = context.get("conversation_history");
    if history == () {
        history = [];
    }

    // 4. Build messages for LLM
    let messages = [
        #{role: "system", content: system_prompt}
    ];

    // Add conversation history
    for msg in history {
        messages.push(msg);
    }

    // Add current user message
    messages.push(#{role: "user", content: user_message});

    // 5. Build available tools list for LLM function calling
    let available_tools = [];

    // Add ephemeral tools
    for tool in ephemeral_tools {
        if tool.interface != () {
            available_tools.push(#{
                name: tool.name,
                description: tool.interface.description,
                parameters: tool.interface.input_params,
            });
        }
    }

    // Add server-side tools (example: web search)
    available_tools.push(#{
        name: "google_search.v1",
        description: "Search the web using Google",
        parameters: [
            #{name: "query", type: "string", required: true}
        ]
    });

    // 6. Call LLM with function calling
    let max_iterations = 10;
    let iteration = 0;
    let final_response = "";

    while iteration < max_iterations {
        iteration += 1;
        log("info", `Agent iteration ${iteration}/${max_iterations}`);

        // Call LLM
        let llm_response = utcp.invoke(LLM_MODEL, #{
            messages: messages,
            tools: available_tools,
            temperature: 0.7,
            max_tokens: 2000
        });

        if llm_response.error != () {
            log("error", `LLM error: ${llm_response.error}`);
            return #{
                response: "I'm sorry, I encountered an error. Please try again.",
                error: llm_response.error
            };
        }

        // Check if LLM wants to call a tool
        if llm_response.tool_calls != () && llm_response.tool_calls.len() > 0 {
            log("info", `LLM requested ${llm_response.tool_calls.len()} tool calls`);

            // Execute tool calls
            let tool_results = [];

            for tool_call in llm_response.tool_calls {
                let tool_name = tool_call.name;
                let tool_args = tool_call.arguments;

                log("info", `Calling tool: ${tool_name} with args: ${tool_args}`);

                // Check if this is an ephemeral tool
                let is_ephemeral = tool_name.starts_with("ephemeral.");

                if is_ephemeral {
                    log("info", `Using LOCAL tool (privacy-safe): ${tool_name}`);
                }

                // Invoke the tool
                let tool_result = utcp.invoke(tool_name, tool_args);

                if tool_result.error != () {
                    log("warn", `Tool ${tool_name} failed: ${tool_result.error}`);
                    tool_results.push(#{
                        tool_call_id: tool_call.id,
                        name: tool_name,
                        error: tool_result.error.message,
                        content: `Error: ${tool_result.error.message}`
                    });
                } else {
                    log("info", `Tool ${tool_name} succeeded`);
                    tool_results.push(#{
                        tool_call_id: tool_call.id,
                        name: tool_name,
                        result: tool_result.data,
                        content: `${tool_result.data}`
                    });
                }
            }

            // Add assistant message with tool calls
            messages.push(#{
                role: "assistant",
                content: llm_response.content,
                tool_calls: llm_response.tool_calls
            });

            // Add tool results
            for result in tool_results {
                messages.push(#{
                    role: "tool",
                    tool_call_id: result.tool_call_id,
                    name: result.name,
                    content: result.content
                });
            }

            // Continue loop to let LLM process tool results
            continue;
        }

        // No more tool calls, we have the final response
        final_response = llm_response.content;

        // Add to history
        messages.push(#{
            role: "assistant",
            content: final_response
        });

        break;
    }

    if iteration >= max_iterations {
        log("warn", "Max iterations reached");
        final_response = "I apologize, but I've reached the maximum number of steps. Please try again or rephrase your question.";
    }

    // 7. Update conversation history (keep last 20 messages)
    history.push(#{role: "user", content: user_message});
    history.push(#{role: "assistant", content: final_response});

    if history.len() > 20 {
        history = history[(history.len() - 20)..];
    }

    context.set("conversation_history", history);

    log("info", `Agent completed. Response length: ${final_response.len()}`);

    return #{
        response: final_response,
        iterations: iteration,
        tools_used: messages.len() - 2  // Subtract system + user messages
    };
}

// ============================================================================
// 4. REFRESH EPHEMERAL TOOLS (Periodic)
// ============================================================================

/// Refresh ephemeral tools cache (call this when client registers new tools)
fn refresh_ephemeral_tools() {
    log("info", "Refreshing ephemeral tools cache...");

    let ephemeral_tools = discover_ephemeral_tools(SESSION_ID, TENANT_ID);
    context.set("ephemeral_tools_cache", ephemeral_tools);

    log("info", `Refreshed ephemeral tools cache: ${ephemeral_tools.len()} tools available`);

    return ephemeral_tools;
}

// ============================================================================
// MAIN ENTRY POINT
// ============================================================================

// Get user input
let user_message = params.get("message");
if user_message == () {
    return #{
        error: "Missing 'message' parameter"
    };
}

// Run chat agent
let result = chat_agent(user_message);

// Return response
return #{
    response: result.response,
    metadata: #{
        iterations: result.iterations,
        tools_used: result.tools_used,
        session_id: SESSION_ID,
        ephemeral_tools_available: context.get("ephemeral_tools_cache").len()
    }
};
