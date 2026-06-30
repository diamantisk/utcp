// Combined Memory & Knowledge Agent Example
//
// This example demonstrates how to use both memory and knowledge tools
// to create a sophisticated agent with:
// - Long-term conversation memory (session-scoped)
// - Persistent knowledge base (agent-scoped)
// - Contextual understanding from both sources

// Agent configuration
let agent_id = "advanced_agent_001";
let session_id = context["session_id"];
let user_message = context["message"];

print(`Processing message for agent ${agent_id}, session ${session_id}`);

// === PHASE 1: Load Agent Knowledge ===
print("Phase 1: Loading agent knowledge base...");

let knowledge = invoke_tool("knowledge.query.v1", #{
    agent_id: agent_id,
    max_results: 50
});

let personality_knowledge = invoke_tool("knowledge.query.v1", #{
    agent_id: agent_id,
    category: "personality"
});

let domain_knowledge = invoke_tool("knowledge.query.v1", #{
    agent_id: agent_id,
    category: "domain_facts"
});

print(`Loaded ${knowledge["results"].len()} knowledge entries`);

// === PHASE 2: Retrieve Relevant Memories ===
print("Phase 2: Retrieving conversation memories...");

// First, check if there's a summary available
let memories = invoke_tool("memory.retrieve.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    max_results: 10
});

let memory_bullets = memories["bullets"];
let memory_summary = memories["summary"];

print(`Retrieved ${memories["memories"].len()} memories`);
if memory_summary != () {
    print("Summary available");
}
if memory_bullets != () {
    print(`${memory_bullets.len()} bullet points available`);
}

// === PHASE 3: Build Context-Aware System Prompt ===
print("Phase 3: Building context-aware system prompt...");

let system_prompt = "You are an advanced AI assistant with the following capabilities:\n\n";

// Add personality
system_prompt += "## Your Personality:\n";
for entry in personality_knowledge["results"] {
    system_prompt += `- ${entry["value"]}\n`;
}

// Add domain knowledge
system_prompt += "\n## Domain Knowledge:\n";
for entry in domain_knowledge["results"] {
    system_prompt += `- ${entry["key"]}: ${entry["value"]}\n`;
}

// Add memory context
if memory_summary != () {
    system_prompt += "\n## Conversation Summary:\n";
    system_prompt += memory_summary + "\n";
}

if memory_bullets != () && memory_bullets.len() > 0 {
    system_prompt += "\n## Key Points from Previous Conversations:\n";
    for bullet in memory_bullets {
        system_prompt += `- ${bullet}\n`;
    }
}

// Add recent conversation history
if memories["memories"].len() > 0 {
    system_prompt += "\n## Recent Conversation:\n";
    for memory in memories["memories"] {
        system_prompt += memory["content"] + "\n";
    }
}

// === PHASE 4: Generate Response ===
print("Phase 4: Generating response...");

let llm_response = invoke_tool("anthropic.claude-3-5-sonnet-20241022.v1", #{
    system: system_prompt,
    messages: [
        #{
            role: "user",
            content: user_message
        }
    ],
    max_tokens: 1500,
    temperature: 0.7
});

let response_text = llm_response["content"];

// === PHASE 5: Store Conversation in Memory ===
print("Phase 5: Storing conversation in memory...");

// Store user message
invoke_tool("memory.store.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    content: `User: ${user_message}`,
    memory_type: "conversational"
});

// Store assistant response
let store_result = invoke_tool("memory.store.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    content: `Assistant: ${response_text}`,
    memory_type: "conversational"
});

let total_memories = store_result["memory_count"];
print(`Total memories in session: ${total_memories}`);

// === PHASE 6: Memory Management ===
print("Phase 6: Managing memory lifecycle...");

// Summarize if conversation gets long
if total_memories > 30 {
    print("Creating hierarchical summary...");
    let summary = invoke_tool("memory.summarize.v1", #{
        agent_id: agent_id,
        session_id: session_id,
        strategy: "hierarchical"
    });
    print(`Summary created (${summary["compression_ratio"]}x compression)`);
}

// Extract bullets periodically
if total_memories % 10 == 0 {
    print("Extracting key bullet points...");
    let bullets = invoke_tool("memory.bullets.v1", #{
        agent_id: agent_id,
        session_id: session_id,
        max_bullets: 15
    });
    print(`Extracted ${bullets["bullets"].len()} bullet points`);
}

// === PHASE 7: Knowledge Base Updates ===
print("Phase 7: Checking for knowledge updates...");

// Detect if user is sharing new information that should be stored
if user_message.contains("my name is") || user_message.contains("I am") {
    print("Detected potential entity information, storing...");
    invoke_tool("knowledge.update.v1", #{
        agent_id: agent_id,
        category: "general",
        key: "user_information_" + timestamp(),
        value: user_message,
        operation: "set"
    });
}

// === Return Response ===
#{
    response: response_text,
    agent_id: agent_id,
    session_id: session_id,
    memory_count: total_memories,
    knowledge_categories: knowledge["categories"],
    has_summary: memory_summary != (),
    has_bullets: memory_bullets != () && memory_bullets.len() > 0
}
