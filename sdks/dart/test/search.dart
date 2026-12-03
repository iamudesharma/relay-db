import 'dart:io';
import 'package:relaydb_client/relaydb_client.dart';

Future<void> main() async {
  final client = RelayClient(Uri.parse(Platform.environment['RELAYDB_ENDPOINT']!), Platform.environment['RELAYDB_API_KEY']!);
  try {
    final query = {'op': 'query', 'query': {'valid_at': 1, 'text': {'text': 'SKU-A.1', 'mode': 'identifier'}}};
    final vector = await client.search('retrieval', {'op': 'get_vector', 'id': 'vector'});
    if (vector['record']['properties']['price'] != 49) throw StateError('Missing typed vector metadata');
    final result = await client.search('retrieval', query);
    if (result['hits'].single['id'] != 'adapter') throw StateError('Missing exact identifier');
    await client.graphTransact('retrieval', [
      {'op': 'delete_node', 'value': 'adapter'},
      {'op': 'delete_vector', 'value': 'vector'}
    ], idempotencyKey: 'remove-searchable');
    final current = await client.search('retrieval', query);
    if (current['hits'].isNotEmpty || current['watermark'] == result['watermark']) {
      throw StateError('Index survived deletion with stale results');
    }
    print('Dart verified exact SKU lookup, atomic deletion and a new visibility watermark.');
  } finally { client.close(); }
}
