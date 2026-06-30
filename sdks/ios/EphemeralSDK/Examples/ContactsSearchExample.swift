import Foundation
import Contacts

/// Example: Register a contacts search tool
///
/// This tool allows the chat agent to search local contacts.
/// Privacy: Only sends matching results, not all contacts.
///
/// Usage in your ViewController:
/// ```swift
/// Task {
///     let client = EphemeralClient(
///         endpoint: "gateway.example.com:50053",
///         sessionId: "user_session_123",
///         jwtToken: authToken,
///         toolPrefix: "mobile"
///     )
///
///     try await client.connect()
///     try await ContactsSearchExample.registerTool(client: client)
///     try await client.run()
/// }
/// ```
@available(iOS 15.0, macOS 12.0, *)
enum ContactsSearchExample {

    static func registerTool(client: EphemeralClient) async throws {
        let interface = ToolInterface(
            description: "Search local contacts by name or phone",
            inputParams: [
                Param(
                    name: "query",
                    type: .string,
                    description: "Search query (name or phone)",
                    required: true
                ),
                Param(
                    name: "max_results",
                    type: .integer,
                    description: "Maximum number of results",
                    defaultValue: 5
                )
            ],
            outputParams: [
                Param(name: "contacts", type: .array),
                Param(name: "count", type: .integer)
            ],
            tags: ["contacts", "mobile", "search"]
        )

        try await client.registerTool("contacts.search.v1", interface: interface) { params in
            try await searchContacts(params: params)
        }
    }

    private static func searchContacts(params: [String: Any]) async throws -> [String: Any] {
        let query = params["query"] as? String ?? ""
        let maxResults = params["max_results"] as? Int ?? 5

        // Check authorization
        let authStatus = CNContactStore.authorizationStatus(for: .contacts)

        guard authStatus == .authorized else {
            throw EphemeralError.authenticationError("Contacts permission required")
        }

        let store = CNContactStore()
        var results: [[String: String]] = []

        let keysToFetch = [
            CNContactGivenNameKey as CNKeyDescriptor,
            CNContactFamilyNameKey as CNKeyDescriptor,
            CNContactPhoneNumbersKey as CNKeyDescriptor
        ]

        let request = CNContactFetchRequest(keysToFetch: keysToFetch)

        try store.enumerateContacts(with: request) { contact, stop in
            if results.count >= maxResults {
                stop.pointee = true
                return
            }

            let fullName = "\(contact.givenName) \(contact.familyName)"

            // Filter by query
            guard fullName.lowercased().contains(query.lowercased()) else {
                return
            }

            let phoneNumber = contact.phoneNumbers.first?.value.stringValue ?? ""

            results.append([
                "name": fullName,
                "phone": sanitizePhone(phoneNumber) // Privacy: mask phone number
            ])
        }

        return [
            "contacts": results,
            "count": results.count
        ]
    }

    private static func sanitizePhone(_ phone: String) -> String {
        // Privacy: Only show last 4 digits
        let digits = phone.filter { $0.isNumber }

        if digits.count > 4 {
            return "***-***-\(digits.suffix(4))"
        } else {
            return "***"
        }
    }
}

/// Example: Register a calendar events tool
@available(iOS 15.0, macOS 12.0, *)
enum CalendarEventsExample {

    static func registerTool(client: EphemeralClient) async throws {
        let interface = ToolInterface(
            description: "Get upcoming calendar events",
            inputParams: [
                Param(
                    name: "days",
                    type: .integer,
                    description: "Number of days ahead",
                    defaultValue: 7
                )
            ],
            outputParams: [
                Param(name: "events", type: .array)
            ],
            tags: ["calendar", "mobile"]
        )

        try await client.registerTool("calendar.events.v1", interface: interface) { params in
            try await getCalendarEvents(params: params)
        }
    }

    private static func getCalendarEvents(params: [String: Any]) async throws -> [String: Any] {
        // TODO: Implement calendar access with EventKit
        // This is a simplified example

        let days = params["days"] as? Int ?? 7
        let events: [[String: String]] = []

        return ["events": events]
    }
}

/// Example: Register a photos tool
@available(iOS 15.0, macOS 12.0, *)
enum PhotosExample {

    static func registerTool(client: EphemeralClient) async throws {
        let interface = ToolInterface(
            description: "Get recent photos",
            inputParams: [
                Param(
                    name: "count",
                    type: .integer,
                    description: "Number of photos to fetch",
                    defaultValue: 10
                )
            ],
            outputParams: [
                Param(name: "photos", type: .array)
            ],
            tags: ["photos", "mobile"]
        )

        try await client.registerTool("photos.recent.v1", interface: interface) { params in
            try await getRecentPhotos(params: params)
        }
    }

    private static func getRecentPhotos(params: [String: Any]) async throws -> [String: Any] {
        // TODO: Implement photo library access with Photos framework
        // This is a simplified example

        let count = params["count"] as? Int ?? 10
        let photos: [[String: Any]] = []

        return ["photos": photos]
    }
}
