<template>
  <div class="chat-container">
    <div class="chat-header">
      <h1>🚀 UTCP Chat</h1>
      <div class="connection-status" :class="{ connected: isConnected }">
        <span class="status-dot"></span>
        {{ isConnected ? 'Connected' : 'Disconnected' }}
      </div>
    </div>

    <div class="chat-messages" ref="messagesContainer">
      <div
        v-for="(msg, index) in messages"
        :key="index"
        class="message"
        :class="msg.type"
      >
        <div class="message-header">
          <span class="message-role">{{ getRoleLabel(msg.type) }}</span>
          <span v-if="msg.timestamp" class="message-time">
            {{ formatTime(msg.timestamp) }}
          </span>
        </div>
        <div class="message-content" v-html="formatMessage(msg.content)"></div>
        <div v-if="msg.metadata" class="message-metadata">
          <span v-if="msg.metadata.tools_used && msg.metadata.tools_used.length > 0" class="tools-used">
            🛠️ Tools: {{ msg.metadata.tools_used.join(', ') }}
          </span>
          <span v-if="msg.metadata.iterations" class="iterations">
            🔄 Iterations: {{ msg.metadata.iterations }}
          </span>
        </div>
        <div v-if="msg.error" class="message-error">
          ⚠️ {{ msg.error }}
        </div>
      </div>

      <div v-if="isTyping" class="message assistant typing">
        <div class="message-header">
          <span class="message-role">Assistant</span>
        </div>
        <div class="message-content">
          <div class="typing-indicator">
            <span></span>
            <span></span>
            <span></span>
          </div>
        </div>
      </div>
    </div>

    <div class="chat-input-container">
      <form @submit.prevent="sendMessage" class="chat-input-form">
        <textarea
          v-model="currentMessage"
          @keydown="handleKeyDown"
          placeholder="Type your message... (Shift+Enter for new line, Enter to send)"
          class="chat-input"
          rows="1"
          ref="inputTextarea"
        ></textarea>
        <button
          type="submit"
          class="send-button"
          :disabled="!currentMessage.trim() || !isConnected"
        >
          <svg width="24" height="24" viewBox="0 0 24 24" fill="none">
            <path d="M22 2L11 13M22 2l-7 20-4-9-9-4 20-7z" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"/>
          </svg>
        </button>
      </form>
    </div>
  </div>
</template>

<script setup>
import { ref, onMounted, onUnmounted, nextTick } from 'vue'
import { OrchestratorClient } from '@utcp/orchestrator-sdk'

const messages = ref([])
const currentMessage = ref('')
const isConnected = ref(false)
const isTyping = ref(false)
const client = ref(null)
const messagesContainer = ref(null)
const inputTextarea = ref(null)

// Build conversation history for context
const getConversationHistory = () => {
  return messages.value
    .filter(msg => msg.type === 'user' || msg.type === 'assistant')
    .map((msg, index) => ({
      id: `${index}`,
      role: msg.type === 'user' ? 'user' : 'assistant',
      content: msg.content,
      timestamp: msg.timestamp,
    }))
}

const connectClient = async () => {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  const host = window.location.hostname
  const port = '8080' // WebSocket server port
  const wsUrl = `${protocol}//${host}:${port}/ws`
  const httpUrl = `${window.location.protocol}//${host}:8000`

  console.log('Connecting to Orchestrator:', wsUrl)

  client.value = new OrchestratorClient({
    websocketUrl: wsUrl,
    httpUrl: httpUrl,
    sessionId: `chat_ui_${Date.now()}`,
    autoReconnect: true,
    maxReconnectAttempts: 10,
    reconnectDelay: 3000,
  })

  // Connection event handlers
  client.value.on('connected', () => {
    console.log('Connected to orchestrator')
    isConnected.value = true
  })

  client.value.on('disconnected', () => {
    console.log('Disconnected from orchestrator')
    isConnected.value = false
    isTyping.value = false
  })

  client.value.on('reconnecting', (data) => {
    console.log(`Reconnecting... (${data.attempt}/${data.maxAttempts})`)
  })

  client.value.on('error', (error) => {
    console.error('Connection error:', error)
    isConnected.value = false
  })

  try {
    await client.value.connect()
  } catch (error) {
    console.error('Failed to connect:', error)
  }
}

const sendMessage = async () => {
  if (!currentMessage.value.trim() || !isConnected.value) {
    return
  }

  const message = currentMessage.value.trim()

  // Add user message to chat
  messages.value.push({
    type: 'user',
    content: message,
    timestamp: Date.now(),
  })

  // Clear input
  currentMessage.value = ''
  isTyping.value = true

  // Reset textarea height
  if (inputTextarea.value) {
    inputTextarea.value.style.height = 'auto'
  }

  scrollToBottom()

  try {
    // Use streaming chat for real-time updates
    let assistantMessage = {
      type: 'assistant',
      content: '',
      metadata: {},
      timestamp: Date.now(),
    }

    let messageIndex = messages.value.length
    messages.value.push(assistantMessage)
    isTyping.value = false

    await client.value.chatStream(
      message,
      (chunk) => {
        if (chunk.type === 'content') {
          // Append content as it streams
          assistantMessage.content += chunk.content
          scrollToBottom()
        } else if (chunk.type === 'tool_call') {
          // Tool call notification (optional: could show in UI)
          console.log(`[Using tool: ${chunk.toolCall?.name}]`)
        } else if (chunk.type === 'done') {
          // Final response with metadata
          if (chunk.response) {
            assistantMessage.metadata = {
              tools_used: chunk.response.toolsUsed || [],
              iterations: chunk.response.metadata?.iterations || 0,
            }
          }
          scrollToBottom()
        } else if (chunk.type === 'error') {
          // Handle errors
          messages.value.push({
            type: 'error',
            content: 'An error occurred',
            error: chunk.error,
            timestamp: Date.now(),
          })
          scrollToBottom()
        }
      },
      getConversationHistory()
    )
  } catch (error) {
    console.error('Failed to send message:', error)
    isTyping.value = false
    messages.value.push({
      type: 'error',
      content: 'Failed to send message',
      error: error.message,
      timestamp: Date.now(),
    })
    scrollToBottom()
  }
}

const handleKeyDown = (event) => {
  if (event.key === 'Enter' && !event.shiftKey) {
    event.preventDefault()
    sendMessage()
  }

  // Auto-resize textarea
  nextTick(() => {
    if (inputTextarea.value) {
      inputTextarea.value.style.height = 'auto'
      inputTextarea.value.style.height = inputTextarea.value.scrollHeight + 'px'
    }
  })
}

const scrollToBottom = () => {
  nextTick(() => {
    if (messagesContainer.value) {
      messagesContainer.value.scrollTop = messagesContainer.value.scrollHeight
    }
  })
}

const getRoleLabel = (type) => {
  const labels = {
    user: 'You',
    assistant: 'Assistant',
    system: 'System',
    error: 'Error',
  }
  return labels[type] || type
}

const formatTime = (timestamp) => {
  const date = new Date(timestamp)
  return date.toLocaleTimeString('en-US', { hour: '2-digit', minute: '2-digit' })
}

const formatMessage = (content) => {
  if (!content) return ''

  // Convert markdown-style code blocks
  let formatted = content.replace(/```(\w+)?\n([\s\S]*?)```/g, (match, lang, code) => {
    return `<pre><code class="language-${lang || 'text'}">${escapeHtml(code.trim())}</code></pre>`
  })

  // Convert inline code
  formatted = formatted.replace(/`([^`]+)`/g, '<code>$1</code>')

  // Convert URLs to links
  formatted = formatted.replace(
    /(https?:\/\/[^\s]+)/g,
    '<a href="$1" target="_blank" rel="noopener noreferrer">$1</a>'
  )

  // Convert line breaks
  formatted = formatted.replace(/\n/g, '<br>')

  return formatted
}

const escapeHtml = (text) => {
  const div = document.createElement('div')
  div.textContent = text
  return div.innerHTML
}

onMounted(() => {
  connectClient()
  scrollToBottom()
})

onUnmounted(() => {
  if (client.value) {
    client.value.disconnect()
  }
})
</script>

<style scoped>
.chat-container {
  display: flex;
  flex-direction: column;
  height: 100vh;
  max-width: 1200px;
  margin: 0 auto;
  background: white;
  box-shadow: 0 0 20px rgba(0, 0, 0, 0.1);
}

.chat-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  padding: 1.5rem 2rem;
  background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
  color: white;
  box-shadow: 0 2px 10px rgba(0, 0, 0, 0.1);
}

.chat-header h1 {
  font-size: 1.5rem;
  font-weight: 600;
}

.connection-status {
  display: flex;
  align-items: center;
  gap: 0.5rem;
  padding: 0.5rem 1rem;
  border-radius: 20px;
  background: rgba(255, 255, 255, 0.2);
  font-size: 0.875rem;
}

.status-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  background: #ef4444;
}

.connection-status.connected .status-dot {
  background: #10b981;
}

.chat-messages {
  flex: 1;
  overflow-y: auto;
  padding: 2rem;
  background: #f9fafb;
}

.message {
  margin-bottom: 1.5rem;
  animation: slideIn 0.3s ease-out;
}

@keyframes slideIn {
  from {
    opacity: 0;
    transform: translateY(10px);
  }
  to {
    opacity: 1;
    transform: translateY(0);
  }
}

.message-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 0.5rem;
}

.message-role {
  font-weight: 600;
  font-size: 0.875rem;
  color: #6b7280;
}

.message-time {
  font-size: 0.75rem;
  color: #9ca3af;
}

.message-content {
  padding: 1rem 1.25rem;
  border-radius: 12px;
  line-height: 1.6;
  max-width: 85%;
}

.message.user .message-content {
  background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
  color: white;
  margin-left: auto;
  border-bottom-right-radius: 4px;
}

.message.assistant .message-content {
  background: white;
  color: #1f2937;
  border: 1px solid #e5e7eb;
  border-bottom-left-radius: 4px;
}

.message.system .message-content {
  background: #f3f4f6;
  color: #6b7280;
  font-size: 0.875rem;
  text-align: center;
  margin: 0 auto;
  max-width: 100%;
}

.message.error .message-content {
  background: #fef2f2;
  color: #991b1b;
  border: 1px solid #fecaca;
}

.message-content :deep(code) {
  background: rgba(0, 0, 0, 0.1);
  padding: 0.2rem 0.4rem;
  border-radius: 4px;
  font-family: 'Monaco', 'Menlo', 'Ubuntu Mono', monospace;
  font-size: 0.875em;
}

.message-content :deep(pre) {
  background: #1f2937;
  color: #f9fafb;
  padding: 1rem;
  border-radius: 8px;
  overflow-x: auto;
  margin: 0.5rem 0;
}

.message-content :deep(pre code) {
  background: none;
  padding: 0;
}

.message-content :deep(a) {
  color: inherit;
  text-decoration: underline;
}

.message-metadata {
  display: flex;
  gap: 1rem;
  margin-top: 0.5rem;
  font-size: 0.75rem;
  color: #6b7280;
}

.tools-used,
.iterations {
  padding: 0.25rem 0.5rem;
  background: #f3f4f6;
  border-radius: 4px;
}

.message-error {
  margin-top: 0.5rem;
  padding: 0.5rem;
  background: #fef2f2;
  border: 1px solid #fecaca;
  border-radius: 4px;
  font-size: 0.875rem;
  color: #991b1b;
}

.typing-indicator {
  display: flex;
  gap: 4px;
  padding: 0.5rem 0;
}

.typing-indicator span {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  background: #9ca3af;
  animation: typing 1.4s infinite;
}

.typing-indicator span:nth-child(2) {
  animation-delay: 0.2s;
}

.typing-indicator span:nth-child(3) {
  animation-delay: 0.4s;
}

@keyframes typing {
  0%, 60%, 100% {
    transform: translateY(0);
    opacity: 0.7;
  }
  30% {
    transform: translateY(-10px);
    opacity: 1;
  }
}

.chat-input-container {
  padding: 1.5rem 2rem;
  background: white;
  border-top: 1px solid #e5e7eb;
}

.chat-input-form {
  display: flex;
  gap: 1rem;
  align-items: flex-end;
}

.chat-input {
  flex: 1;
  padding: 0.75rem 1rem;
  border: 2px solid #e5e7eb;
  border-radius: 12px;
  font-size: 1rem;
  font-family: inherit;
  resize: none;
  max-height: 150px;
  transition: border-color 0.2s;
}

.chat-input:focus {
  outline: none;
  border-color: #667eea;
}

.send-button {
  padding: 0.75rem 1rem;
  background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
  color: white;
  border: none;
  border-radius: 12px;
  cursor: pointer;
  transition: transform 0.2s, opacity 0.2s;
  display: flex;
  align-items: center;
  justify-content: center;
}

.send-button:hover:not(:disabled) {
  transform: translateY(-2px);
}

.send-button:disabled {
  opacity: 0.5;
  cursor: not-allowed;
}

.send-button svg {
  width: 20px;
  height: 20px;
}
</style>
