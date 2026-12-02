import 'dart:convert';
import 'dart:io';

import '../lib/relaydb_client.dart';

Future<void> main(List<String> arguments) async {
  final client = RelayClient(
    Uri.parse(Platform.environment['RELAYDB_ENDPOINT']!),
    Platform.environment['RELAYDB_API_KEY']!,
  );
  final query = jsonDecode(arguments.single) as Map<String, dynamic>;
  final result = await client.graphMemoryContext(query);
  if (result['complete'] != true ||
      (result['context']['records'] as List).length != 3 ||
      (result['links'] as List).length != 3) {
    throw StateError('expected a complete graph and memory context with three links');
  }
}
