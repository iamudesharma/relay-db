import 'dart:io';

import 'package:relaydb_client/relaydb_client.dart';

Future<void> main() async {
  final client = RelayClient(
    Uri.parse(Platform.environment['RELAYDB_URL']!),
    Platform.environment['RELAYDB_API_KEY']!,
  );
  try {
    final capabilities = await client.capabilities();
    assert(capabilities['backend'] == 'sqlite');
    final names = (capabilities['tools'] as List)
        .map((tool) => (tool as JsonObject)['name'])
        .toSet();
    assert(names.contains('relaydb_v1_record_get'));
    assert(!names.contains('relaydb_v1_record_mutate'));
    final result = await client.callTool('relaydb_v1_record_get', {
      'collection': 'knowledge',
      'id': 'txn-1',
    });
    assert(result['result']['body']['epoch'] == 1);
    assert(result['evidence'][0]['id'] == 'txn-1');
    try {
      await client.callTool('relaydb_v1_record_mutate', {});
      throw StateError('read-only write accepted');
    } on ProtocolException catch (error) {
      assert(error.code == 'FORBIDDEN');
    }
  } finally {
    client.close();
  }
}
