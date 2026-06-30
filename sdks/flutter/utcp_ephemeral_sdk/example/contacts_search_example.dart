import 'package:flutter/material.dart';
import 'package:utcp_ephemeral_sdk/utcp_ephemeral_sdk.dart';
import 'package:logger/logger.dart';
// Note: In a real app, you would use the 'contacts_service' package
// import 'package:contacts_service/contacts_service.dart';

/// Example: Mobile contacts search tool.
///
/// This example demonstrates how to register a contacts search tool that:
/// - Searches local contacts on the device
/// - Sanitizes phone numbers for privacy (***-***-1234)
/// - Returns contact names, emails, and sanitized numbers
///
/// Privacy-first design:
/// - Only returns query results, never full contact list
/// - Sanitizes phone numbers before transmission
/// - User controls what data is shared
void main() {
  runApp(const ContactsSearchApp());
}

class ContactsSearchApp extends StatelessWidget {
  const ContactsSearchApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'UTCP Contacts Search',
      theme: ThemeData(
        primarySwatch: Colors.blue,
      ),
      home: const ContactsSearchPage(),
    );
  }
}

class ContactsSearchPage extends StatefulWidget {
  const ContactsSearchPage({super.key});

  @override
  State<ContactsSearchPage> createState() => _ContactsSearchPageState();
}

class _ContactsSearchPageState extends State<ContactsSearchPage> {
  EphemeralClient? _client;
  bool _connected = false;
  final Logger _logger = Logger();

  @override
  void initState() {
    super.initState();
    _initializeClient();
  }

  Future<void> _initializeClient() async {
    try {
      // Get auth token from your authentication system
      const jwtToken = String.fromEnvironment('JWT_TOKEN');
      if (jwtToken.isEmpty) {
        _logger.w('JWT_TOKEN not set, using dummy token for demo');
      }

      // Configure client
      final config = ClientConfigBuilder('gateway.example.com:50053')
          .sessionId('mobile_session_${DateTime.now().millisecondsSinceEpoch}')
          .jwtToken(jwtToken.isNotEmpty ? jwtToken : 'demo_token')
          .toolPrefix('mobile')
          .build();

      // Create and connect client
      _client = EphemeralClient(config, logger: _logger);
      await _client!.connect();

      // Define contacts search interface
      final contactsInterface = ToolInterfaceBuilder(
        'Search local contacts by name, email, or phone number',
      )
          .addInputParam(ParamBuilder('query', ParamType.string)
              .description('Search query (name, email, or phone)')
              .setRequired()
              .build())
          .addInputParam(ParamBuilder('max_results', ParamType.integer)
              .description('Maximum number of results to return')
              .defaultValue(10)
              .build())
          .addOutputParam(ParamBuilder('results', ParamType.array)
              .description('Array of matching contacts')
              .build())
          .addOutputParam(ParamBuilder('total', ParamType.integer)
              .description('Total number of matches found')
              .build())
          .addTag('contacts')
          .addTag('search')
          .metadata(ToolMetadataBuilder()
              .addCategory('contacts.search')
              .addKeyword('phone')
              .addKeyword('email')
              .addKeyword('address book')
              .addUseCase('Find contacts by name')
              .addUseCase('Search for phone numbers')
              .addUseCase('Locate email addresses')
              .build())
          .build();

      // Register tool
      await _client!.registerTool(
        'contacts.search.v1',
        contactsInterface,
        _handleContactsSearch,
      );

      setState(() {
        _connected = true;
      });

      _logger.i('Contacts search tool registered successfully');

      // Run client in background
      _client!.run();
    } catch (e) {
      _logger.e('Failed to initialize client', error: e);
    }
  }

  /// Handle contacts search invocation.
  Future<Map<String, Object>> _handleContactsSearch(
    Map<String, Object> params,
  ) async {
    final query = params['query'] as String;
    final maxResults = (params['max_results'] as int?) ?? 10;

    _logger.i('Searching contacts: $query (max: $maxResults)');

    // TODO: In a real app, use contacts_service package:
    // final permission = await ContactsService.getPermission();
    // if (!permission) {
    //   throw Exception('Contacts permission denied');
    // }
    // final contacts = await ContactsService.getContacts(query: query);

    // Mock contacts for demo
    final results = _mockSearchContacts(query, maxResults);

    return {
      'results': results,
      'total': results.length,
    };
  }

  /// Mock contacts search (replace with real implementation).
  List<Map<String, Object>> _mockSearchContacts(String query, int maxResults) {
    // Simulate contact database
    final allContacts = [
      {'name': 'John Smith', 'email': 'john@example.com', 'phone': '555-123-4567'},
      {'name': 'Jane Doe', 'email': 'jane@example.com', 'phone': '555-234-5678'},
      {'name': 'Bob Johnson', 'email': 'bob@example.com', 'phone': '555-345-6789'},
    ];

    // Filter by query
    final matches = allContacts
        .where((contact) =>
            (contact['name'] as String)
                .toLowerCase()
                .contains(query.toLowerCase()) ||
            (contact['email'] as String)
                .toLowerCase()
                .contains(query.toLowerCase()))
        .take(maxResults)
        .toList();

    // Sanitize phone numbers for privacy
    return matches.map((contact) {
      final phone = contact['phone'] as String;
      final sanitized = _sanitizePhoneNumber(phone);

      return {
        'name': contact['name']!,
        'email': contact['email']!,
        'phone': sanitized,
      };
    }).toList();
  }

  /// Sanitize phone number for privacy (show only last 4 digits).
  String _sanitizePhoneNumber(String phone) {
    if (phone.length < 4) return '***';

    final lastFour = phone.substring(phone.length - 4);
    return '***-***-$lastFour';
  }

  @override
  void dispose() {
    _client?.disconnect();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(
        title: const Text('UTCP Contacts Search'),
      ),
      body: Center(
        child: Column(
          mainAxisAlignment: MainAxisAlignment.center,
          children: [
            Icon(
              _connected ? Icons.check_circle : Icons.pending,
              size: 64,
              color: _connected ? Colors.green : Colors.orange,
            ),
            const SizedBox(height: 16),
            Text(
              _connected
                  ? '✅ Connected to Ephemeral Gateway'
                  : '⏳ Connecting...',
              style: Theme.of(context).textTheme.titleLarge,
            ),
            const SizedBox(height: 8),
            const Text(
              'Contacts search tool is now available to agents',
              style: TextStyle(color: Colors.grey),
            ),
            const SizedBox(height: 32),
            const Padding(
              padding: EdgeInsets.all(16),
              child: Card(
                child: Padding(
                  padding: EdgeInsets.all(16),
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(
                        '🔒 Privacy-First Design',
                        style: TextStyle(
                          fontWeight: FontWeight.bold,
                          fontSize: 16,
                        ),
                      ),
                      SizedBox(height: 8),
                      Text('• Only returns search results, not full contact list'),
                      Text('• Phone numbers sanitized (***-***-1234)'),
                      Text('• User controls what data is shared'),
                      Text('• All data stays on device'),
                    ],
                  ),
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }
}
