import 'dart:io';
import '../lib/relaydb_client.dart';

Future<void> main() async {
  final client = RelayClient(Uri.parse(Platform.environment['RELAYDB_ENDPOINT']!), Platform.environment['RELAYDB_API_KEY']!);
  final outcome = await client.persistentMemory('decisions', {'op':'recall', 'query': {
    'subject':'release', 'properties':{'approved':true}, 'valid_at_ms':150,
  }}, scope: 'shared');
  final records = outcome['records'] as List;
  if (records.length != 1 || records[0]['version'] != 2 || records[0]['polarity'] != 'negative') {
    throw StateError('current negative memory was missing');
  }
  stdout.writeln('Dart verified a structured recall of the current negative preference.');
}
