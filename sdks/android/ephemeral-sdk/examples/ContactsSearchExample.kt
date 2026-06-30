package com.utcp.ephemeral.examples

import android.Manifest
import android.content.Context
import android.content.pm.PackageManager
import android.provider.ContactsContract
import androidx.core.content.ContextCompat
import com.utcp.ephemeral.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext

/**
 * Example: Register a contacts search tool
 *
 * This tool allows the chat agent to search local contacts.
 * Privacy: Only sends matching results, not all contacts.
 *
 * Usage in your Activity/Fragment:
 * ```kotlin
 * val client = EphemeralClient.Builder(context)
 *     .endpoint("gateway.example.com:50053")
 *     .sessionId("user_session_123")
 *     .jwtToken(authToken)
 *     .toolPrefix("mobile")
 *     .build()
 *
 * lifecycleScope.launch {
 *     client.connect()
 *     ContactsSearchExample.registerTool(context, client)
 *     client.run()
 * }
 * ```
 */
object ContactsSearchExample {

    suspend fun registerTool(context: Context, client: EphemeralClient) {
        val interface_ = ToolInterface(
            description = "Search local contacts by name or phone",
            inputParams = listOf(
                Param(
                    name = "query",
                    type = ParamType.STRING,
                    description = "Search query (name or phone)",
                    required = true
                ),
                Param(
                    name = "max_results",
                    type = ParamType.INTEGER,
                    description = "Maximum number of results",
                    default = 5
                )
            ),
            outputParams = listOf(
                Param(name = "contacts", type = ParamType.ARRAY),
                Param(name = "count", type = ParamType.INTEGER)
            ),
            tags = listOf("contacts", "mobile", "search")
        )

        client.registerTool("contacts.search.v1", interface_) { params ->
            searchContacts(context, params)
        }
    }

    private suspend fun searchContacts(
        context: Context,
        params: Map<String, Any?>
    ): Map<String, Any?> = withContext(Dispatchers.IO) {
        // Check permission
        if (ContextCompat.checkSelfPermission(context, Manifest.permission.READ_CONTACTS)
            != PackageManager.PERMISSION_GRANTED) {
            throw SecurityException("READ_CONTACTS permission required")
        }

        val query = params["query"] as? String ?: ""
        val maxResults = (params["max_results"] as? Number)?.toInt() ?: 5

        val results = mutableListOf<Map<String, String>>()

        val cursor = context.contentResolver.query(
            ContactsContract.CommonDataKinds.Phone.CONTENT_URI,
            arrayOf(
                ContactsContract.CommonDataKinds.Phone.DISPLAY_NAME,
                ContactsContract.CommonDataKinds.Phone.NUMBER
            ),
            null,
            null,
            null
        )

        cursor?.use {
            val nameColumn = it.getColumnIndex(ContactsContract.CommonDataKinds.Phone.DISPLAY_NAME)
            val numberColumn = it.getColumnIndex(ContactsContract.CommonDataKinds.Phone.NUMBER)

            while (it.moveToNext() && results.size < maxResults) {
                val name = it.getString(nameColumn) ?: ""
                val number = it.getString(numberColumn) ?: ""

                // Filter by query
                if (name.contains(query, ignoreCase = true) ||
                    number.contains(query)) {

                    results.add(mapOf(
                        "name" to name,
                        "phone" to sanitizePhone(number) // Privacy: mask phone number
                    ))
                }
            }
        }

        mapOf(
            "contacts" to results,
            "count" to results.size
        )
    }

    private fun sanitizePhone(phone: String): String {
        // Privacy: Only show last 4 digits
        return if (phone.length > 4) {
            "***-***-${phone.takeLast(4)}"
        } else {
            "***"
        }
    }
}

/**
 * Example: Register a calendar events tool
 */
object CalendarEventsExample {

    suspend fun registerTool(context: Context, client: EphemeralClient) {
        val interface_ = ToolInterface(
            description = "Get upcoming calendar events",
            inputParams = listOf(
                Param(
                    name = "days",
                    type = ParamType.INTEGER,
                    description = "Number of days ahead",
                    default = 7
                )
            ),
            outputParams = listOf(
                Param(name = "events", type = ParamType.ARRAY)
            ),
            tags = listOf("calendar", "mobile")
        )

        client.registerTool("calendar.events.v1", interface_) { params ->
            getCalendarEvents(context, params)
        }
    }

    private suspend fun getCalendarEvents(
        context: Context,
        params: Map<String, Any?>
    ): Map<String, Any?> = withContext(Dispatchers.IO) {
        // Check permission
        if (ContextCompat.checkSelfPermission(context, Manifest.permission.READ_CALENDAR)
            != PackageManager.PERMISSION_GRANTED) {
            throw SecurityException("READ_CALENDAR permission required")
        }

        val days = (params["days"] as? Number)?.toInt() ?: 7
        val events = mutableListOf<Map<String, String>>()

        // TODO: Query calendar provider
        // This is a simplified example

        mapOf("events" to events)
    }
}
