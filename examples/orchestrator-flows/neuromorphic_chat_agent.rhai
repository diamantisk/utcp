/// Neuromorphic Chat Agent - Fast/Slow Pathways with Guards
///
/// Architecture:
/// - Fast Path: Toxicity → Sentiment → Intent (~120ms)
/// - Slow Path: LLM response (~500-2000ms)
///
/// Features:
/// - Pre-LLM toxicity guard (blocks harmful content)
/// - Adaptive sentiment tracking (every 5 messages)
/// - Intent-based tool filtering
/// - Real-time output monitoring
///
/// Usage:
/// ```bash
/// grpcurl -d '{
///   "flow_name": "neuromorphic_chat_agent",
///   "inputs": {
///     "message": {"string_value": "Hello!"},
///     "agent_id": {"string_value": "alice"}
///   }
/// }' -plaintext localhost:50052 orchestrator.v1.FlowOrchestratorV1/Execute
/// ```

// ============================================================================
// Configuration
// ============================================================================

let TOXICITY_THRESHOLD = 0.8;
let SENTIMENT_SAMPLE_INTERVAL = 5; // Check every 5 messages
let MAX_CONTEXT_MESSAGES = 20;

// ============================================================================
// Input Validation
// ============================================================================

let user_message = context.inputs.get("message", "");
if user_message == "" {
    return #{ error: "Missing required parameter: message" };
}

let agent_id = context.inputs.get("agent_id", "default");
let session_id = context.session_id;

log_info(`Neuromorphic chat agent started - session=${session_id}, agent=${agent_id}`);

// ============================================================================
// FAST PATH: Pre-LLM Guards (~120ms total)
// ============================================================================

log_info("Running fast path guards...");

// GUARD 1: Toxicity Check (Reflex - Always Run)
log_info("  [1/3] Toxicity guard...");
publish_message_received(session_id, agent_id, user_message);

let toxicity_result = invoke("toxicity.check.v1", #{
    text: user_message,
    threshold: TOXICITY_THRESHOLD
});

if toxicity_result.is_toxic {
    let score = toxicity_result.score;
    log_warn(`Blocked toxic message: score=${score}`);

    // Publish guard triggered event
    publish_guard_triggered(session_id, "toxicity", "blocked", score);

    return #{
        response: "I can't assist with that request. Please keep our conversation respectful.",
        blocked: true,
        reason: "toxic_content",
        score: score
    };
}

log_info(`  ✓ Toxicity check passed (score=${toxicity_result.score})`);

// GUARD 2: Sentiment Analysis (Emotional Modulator - Adaptive Sampling)
let sentiment_feedback = "";
let message_count = get_context_value("message_count", 0) + 1;
set_context_value("message_count", message_count);

if message_count % SENTIMENT_SAMPLE_INTERVAL == 0 {
    log_info(`  [2/3] Sentiment analysis (sampled at message ${message_count})...`);

    let sentiment_result = invoke("sentiment.analyze.v1", #{
        text: user_message
    });

    let sentiment_label = sentiment_result.label;
    let sentiment_score = sentiment_result.score;

    // Store for trend tracking
    set_context_value("last_sentiment", sentiment_label);
    set_context_value("last_sentiment_score", sentiment_score);

    // Inject emotion feedback into system prompt
    if sentiment_label == "negative" && sentiment_score > 0.7 {
        sentiment_feedback = "\n\nNote: User seems frustrated or upset (confidence: " + sentiment_score + "). Be extra patient, empathetic, and solution-oriented. Offer to escalate to a human if the issue persists.";
        log_info(`  ✓ Negative sentiment detected (score=${sentiment_score}) - injecting empathy prompt`);
    } else if sentiment_label == "positive" && sentiment_score > 0.8 {
        sentiment_feedback = "\n\nNote: User is happy and enthusiastic (confidence: " + sentiment_score + "). Match their positive energy and be conversational.";
        log_info(`  ✓ Positive sentiment detected (score=${sentiment_score}) - matching enthusiasm`);
    } else {
        log_info(`  ✓ Neutral sentiment (label=${sentiment_label}, score=${sentiment_score})`);
    }
} else {
    log_info(`  [2/3] Sentiment analysis (skipped - next sample at message ${(message_count / SENTIMENT_SAMPLE_INTERVAL + 1) * SENTIMENT_SAMPLE_INTERVAL})`);
}

// GUARD 3: Intent Classification (Attention Gate - Conditional)
let available_tools = [];
let intent_info = "";

// Only run intent classifier on complex or ambiguous messages
if user_message.len() > 100 || user_message.contains("?") {
    log_info("  [3/3] Intent classification (conditional - long/question message)...");

    let intent_result = invoke("intent.classify.v1", #{
        text: user_message
    });

    let intent_label = intent_result.label;
    let intent_score = intent_result.score;

    // Filter tools based on detected intent
    if intent_label == "chitchat" {
        // Casual conversation - only memory/knowledge tools
        available_tools = ["memory.retrieve.v1", "knowledge.query.v1"];
        intent_info = " [Intent: Chitchat - conversational tools only]";
    } else if intent_label == "command" {
        // Action request - enable script runner, webhooks, etc.
        available_tools = ["memory.retrieve.v1", "knowledge.query.v1", "script_runner.execute.v1", "webhook.send.v1"];
        intent_info = " [Intent: Command - action tools enabled]";
    } else if intent_label == "help" {
        // Help seeking - enable all tools + human escalation
        available_tools = ["memory.retrieve.v1", "knowledge.query.v1", "help.escalate.v1"];
        intent_info = " [Intent: Help - escalation available]";
    } else {
        // Default: standard conversation tools
        available_tools = ["memory.retrieve.v1", "knowledge.query.v1"];
        intent_info = ` [Intent: ${intent_label}]`;
    }

    log_info(`  ✓ Intent detected: ${intent_label} (score=${intent_score}) - ${available_tools.len()} tools available`);
} else {
    log_info("  [3/3] Intent classification (skipped - message too short or not a question)");
    available_tools = ["memory.retrieve.v1", "knowledge.query.v1"]; // Default tools
}

log_info("Fast path guards completed successfully");

// ============================================================================
// SLOW PATH: LLM Response (~500-2000ms)
// ============================================================================

log_info("Entering slow path (LLM processing)...");

// Retrieve conversation history from memory
log_info("Retrieving conversation context...");
let memory_result = invoke("memory.retrieve.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    max_results: MAX_CONTEXT_MESSAGES
});

let conversation_history = memory_result.events || [];
log_info(`Retrieved ${conversation_history.len()} messages from memory`);

// Build conversation context
let messages = [];

// System prompt with injected feedback
let system_prompt = "You are a helpful, friendly AI assistant." + sentiment_feedback + intent_info;

messages.push(#{
    role: "system",
    content: system_prompt
});

// Add conversation history
for event in conversation_history {
    messages.push(#{
        role: event.role,
        content: event.content
    });
}

// Add current message
messages.push(#{
    role: "user",
    content: user_message
});

// Invoke LLM (publish events for tapping)
log_info("Invoking LLM...");
let llm_start_time = unix_timestamp();
publish_llm_started(session_id, "gpt-4o-mini", estimate_tokens(user_message));

let llm_result = invoke("openai.chat.v1", #{
    messages: messages,
    model: "gpt-4o-mini",
    temperature: 0.7,
    max_tokens: 500
});

let llm_end_time = unix_timestamp();
let llm_latency = llm_end_time - llm_start_time;

let assistant_response = llm_result.content || llm_result.message || "I apologize, I couldn't generate a response.";

// Publish LLM completion event
let total_tokens = llm_result.usage.total_tokens || 0;
publish_llm_completed(session_id, assistant_response, total_tokens, llm_latency);

log_info(`LLM response generated (latency=${llm_latency}ms, tokens=${total_tokens})`);

// ============================================================================
// Post-Processing: Store in Memory
// ============================================================================

log_info("Storing conversation in memory...");

// Store user message
invoke("memory.store.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    content: user_message,
    role: "user",
    memory_type: "conversation"
});

// Store assistant response
invoke("memory.store.v1", #{
    agent_id: agent_id,
    session_id: session_id,
    content: assistant_response,
    role: "assistant",
    memory_type: "conversation"
});

log_info("Conversation stored successfully");

// ============================================================================
// Return Response
// ============================================================================

log_info("Neuromorphic chat agent completed successfully");

#{
    response: assistant_response,
    metadata: #{
        session_id: session_id,
        agent_id: agent_id,
        message_count: message_count,
        toxicity_score: toxicity_result.score,
        sentiment: get_context_value("last_sentiment", "neutral"),
        intent: intent_info,
        llm_latency_ms: llm_latency,
        llm_tokens: total_tokens,
        fast_path_completed: true,
        guards_passed: true
    }
}

// ============================================================================
// Helper Functions
// ============================================================================

fn unix_timestamp() {
    // TODO: Implement proper timestamp function
    0
}

fn estimate_tokens(text) {
    // Rough estimate: ~4 chars per token
    (text.len() / 4) + 1
}

fn get_context_value(key, default_value) {
    // TODO: Implement context storage
    default_value
}

fn set_context_value(key, value) {
    // TODO: Implement context storage
}
