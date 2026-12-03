import 'dart:io';
import 'package:relaydb_client/relaydb_client.dart';

Future<void> main() async {
  final client = RelayClient(
    Uri.parse(Platform.environment['RELAYDB_ENDPOINT']!),
    Platform.environment['RELAYDB_API_KEY']!,
  );
  try {
    for (final time in [50, 100]) {
      final result = await client.graphRag('knowledge', {
        'op': 'context',
        'query': {
          'valid_at': time,
          'retrieval': {
            'mode': 'identifier',
            'id': 'FR-SKU.42',
          },
        },
      });
      final evidence = result['evidence'] as List;
      if (time == 50 &&
          (evidence.length != 1 || !(evidence.single['quote'] as String).contains('Compatibilité'))) {
        throw StateError('Missing French source evidence');
      }
      if (time == 100 && evidence.isNotEmpty) {
        throw StateError('Expired source returned as current evidence');
      }
    }
    print('Dart verified multilingual evidence and the exclusive validity endpoint.');
  } finally {
    client.close();
  }
}
