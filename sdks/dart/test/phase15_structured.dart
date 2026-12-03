import 'dart:io';

import '../lib/relaydb_client.dart';

Future<void> main() async {
  final client = RelayClient(Uri.parse(Platform.environment['RELAYDB_ENDPOINT']!),
      Platform.environment['RELAYDB_API_KEY']!);
  final result = await client.queryDocuments('release', {
    'scan_limit': 10,
    'filters': [{'field': 'tag', 'value': 'stable'}],
    'select': {'kind': 'aggregate', 'sum_field': 'n'},
  });
  if (result['count'] != 2 || result['sum'] != 10 || result['complete'] != true) {
    throw StateError('Unexpected scoped aggregate');
  }
}
