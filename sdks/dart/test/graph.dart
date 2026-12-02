import 'dart:io';

import 'package:relaydb_client/relaydb_client.dart';

Future<void> main() async {
  final client = RelayClient(
    Uri.parse(Platform.environment['RELAYDB_ENDPOINT']!),
    Platform.environment['RELAYDB_API_KEY']!,
  );
  try {
    final result = await client.graphQuery('demo', {
      'valid_at': 5,
      'operation': {'op': 'current_preferences', 'customer': 'customer'},
    });
    if (result['data']['relationships'].single['edge']['to'] != 'brand') {
      throw StateError('Missing shared preference');
    }
    try {
      await client.graphQuery('demo', {
        'valid_at': 5,
        'limits': {'max_result_bytes': 256},
        'operation': {'op': 'get_node', 'id': 'customer'},
      });
      throw StateError('Expected graph overflow');
    } on ProtocolException catch (error) {
      if (error.code != 'OVERLOADED' || error.reason != 'result_bytes') rethrow;
    }
    final receipt = await client.graphTransact('demo', [
      {'op': 'delete_edge', 'value': 'pref'},
    ], idempotencyKey: 'remove-preference');
    if (receipt['committed'] != true)
      throw StateError('Missing durable receipt');
    final after = await client.graphQuery('demo', {
      'valid_at': 5,
      'operation': {'op': 'current_preferences', 'customer': 'customer'},
    });
    if (after['data']['relationships'].isNotEmpty)
      throw StateError('Edge survived deletion');
    print('Dart verified preference retrieval and atomic deletion');
  } finally {
    client.close();
  }
}
