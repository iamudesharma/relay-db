import 'dart:io';

import '../lib/relaydb_client.dart';

Future<void> main() async {
  final client = RelayClient(
    Uri.parse(Platform.environment['RELAYDB_ENDPOINT']!),
    Platform.environment['RELAYDB_API_KEY']!,
  );
  final result = await client.persistentMemory('embedding-reindex', {
    'op': 'reindex_embedding',
    'embedding': {'model': 'fixture', 'version': '1', 'dimensions': 3},
  });
  if (result['kind'] != 'reindexed' ||
      result['indexed'] != 0 ||
      result['next_after'] != null ||
      result['complete'] != true) {
    throw StateError('expected verified reuse of the prepared memory artifact');
  }
}
