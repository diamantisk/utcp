// Knowledge-Based Agent Example
//
// This example demonstrates how to use knowledge tools to create an agent
// with persistent domain knowledge, personality, and instructions.
//
// Features:
// - Query agent's knowledge base
// - Update domain facts
// - Store personality traits
// - Manage instructions and rules

// Agent configuration
let agent_id = "knowledge_agent_001";

// 1. Initialize agent knowledge (first-time setup)
// This would typically be done once during agent creation

// Store domain facts
invoke_tool("knowledge.update.v1", #{
    agent_id: agent_id,
    category: "domain_facts",
    key: "company_name",
    value: "Acme Corporation",
    operation: "set"
});

invoke_tool("knowledge.update.v1", #{
    agent_id: agent_id,
    category: "domain_facts",
    key: "primary_business",
    value: "Software development and consulting services",
    operation: "set"
});

// Store personality traits
invoke_tool("knowledge.update.v1", #{
    agent_id: agent_id,
    category: "personality",
    key: "tone",
    value: "Professional, helpful, and friendly",
    operation: "set"
});

invoke_tool("knowledge.update.v1", #{
    agent_id: agent_id,
    category: "personality",
    key: "communication_style",
    value: "Clear and concise, uses examples when helpful",
    operation: "set"
});

// Store instructions
invoke_tool("knowledge.update.v1", #{
    agent_id: agent_id,
    category: "instructions",
    key: "greeting_rule",
    value: "Always greet users warmly and ask how you can help",
    operation: "set"
});

invoke_tool("knowledge.update.v1", #{
    agent_id: agent_id,
    category: "instructions",
    key: "data_handling",
    value: "Never share confidential company information without authorization",
    operation: "set"
});

print("Agent knowledge base initialized");

// 2. Query knowledge base to build agent context
let all_knowledge = invoke_tool("knowledge.query.v1", #{
    agent_id: agent_id,
    max_results: 50
});

print(`Retrieved ${all_knowledge["results"].len()} knowledge entries from ${all_knowledge["categories"].len()} categories`);

// 3. Build system prompt from knowledge
let system_prompt = "You are an AI assistant with the following knowledge:\n\n";

// Add domain facts
let domain_query = invoke_tool("knowledge.query.v1", #{
    agent_id: agent_id,
    category: "domain_facts"
});

system_prompt += "## Domain Knowledge:\n";
for entry in domain_query["results"] {
    system_prompt += `- ${entry["key"]}: ${entry["value"]}\n`;
}

// Add personality
let personality_query = invoke_tool("knowledge.query.v1", #{
    agent_id: agent_id,
    category: "personality"
});

system_prompt += "\n## Personality:\n";
for entry in personality_query["results"] {
    system_prompt += `- ${entry["key"]}: ${entry["value"]}\n`;
}

// Add instructions
let instructions_query = invoke_tool("knowledge.query.v1", #{
    agent_id: agent_id,
    category: "instructions"
});

system_prompt += "\n## Instructions:\n";
for entry in instructions_query["results"] {
    system_prompt += `- ${entry["key"]}: ${entry["value"]}\n`;
}

// 4. Generate response using LLM with knowledge context
let user_message = context["message"];

let llm_response = invoke_tool("anthropic.claude-3-5-sonnet-20241022.v1", #{
    system: system_prompt,
    messages: [
        #{
            role: "user",
            content: user_message
        }
    ],
    max_tokens: 1000
});

// 5. Optional: Update knowledge based on conversation
// For example, if user provides new information about the company
if user_message.contains("our new product") {
    print("Detected potential knowledge update, storing for review...");
    invoke_tool("knowledge.update.v1", #{
        agent_id: agent_id,
        category: "general",
        key: "pending_update_" + timestamp(),
        value: `User mentioned: ${user_message}`,
        operation: "set"
    });
}

// Return response
#{
    response: llm_response["content"],
    agent_id: agent_id,
    knowledge_categories: all_knowledge["categories"]
}
