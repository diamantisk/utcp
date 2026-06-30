// Memory-Enabled Agent Example
//
// This example demonstrates how to use the memory tools to create an agent
// with long-term conversation memory.
//
// Features:
// - Store conversation history
// - Retrieve relevant past conversations
// - Summarize long conversations
// - Extract key bullet points

// Agent configuration
let agent_id = "memory_agent_001";
let session_id = context["session_id"];

// 1. Store the current user message in memory
let store_result = invoke_tool("memory.store.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    content: `User: ${context["message"]}`,
    memory_type: "conversational"
});

print(`Memory stored: ${store_result}`);

// 2. Retrieve recent relevant memories
let retrieve_result = invoke_tool("memory.retrieve.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    max_results: 5
});

let memories = retrieve_result["memories"];
print(`Retrieved ${memories.len()} memories`);

// 3. Build context from memories
let memory_context = "";
for memory in memories {
    memory_context += memory["content"] + "\n";
}

// 4. Generate response using LLM with memory context
let llm_prompt = `You are a helpful assistant with access to conversation history.

Previous conversation:
${memory_context}

Current user message: ${context["message"]}

Please provide a helpful response that takes into account the conversation history.`;

let llm_response = invoke_tool("anthropic.claude-3-5-sonnet-20241022.v1", #{
    messages: [
        #{
            role: "user",
            content: llm_prompt
        }
    ],
    max_tokens: 1000
});

// 5. Store the assistant's response in memory
invoke_tool("memory.store.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    content: `Assistant: ${llm_response["content"]}`,
    memory_type: "conversational"
});

// 6. Optional: Summarize if memory gets too long
let memory_count = store_result["memory_count"];
if memory_count > 20 {
    print("Memory count exceeds 20, creating summary...");
    let summary_result = invoke_tool("memory.summarize.v1", #{
        agent_id: agent_id,
        session_id: session_id,
        strategy: "hierarchical"
    });
    print(`Summary created with ${summary_result["compression_ratio"]}x compression`);
}

// 7. Optional: Extract bullets for quick recall
if memory_count % 10 == 0 {
    print("Extracting bullet points...");
    let bullets_result = invoke_tool("memory.bullets.v1", #{
        agent_id: agent_id,
        session_id: session_id,
        max_bullets: 10
    });
    print(`Extracted ${bullets_result["bullets"].len()} key points`);
}

// Return response
#{
    response: llm_response["content"],
    memory_count: memory_count,
    agent_id: agent_id
}
