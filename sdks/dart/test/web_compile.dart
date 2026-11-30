import 'dart:convert';

import 'package:http/http.dart' as http;
import 'package:relaydb_client/relaydb_client.dart';

Future<void> main() async {
  final config = jsonDecode(
    (await http.get(Uri.base.resolve('/dart-config'))).body,
  ) as JsonObject;
  final client = RelayClient(
    Uri.parse(config['endpoint'] as String),
    config['credential'] as String,
  );
  try {
    final after = await client.command({'op': 'event_head'}) as JsonObject;
    await client.command({
      'op': 'transact',
      'mutations': [
        {
          'op': 'insert',
          'collection': 'browser',
          'document': {'id': 'dart', 'body': <String, Object?>{}},
        },
      ],
    });
    await client.subscribe(
      (page) {
        final event = (page['events'] as List<dynamic>).first as JsonObject;
        if (event['record_id'] != 'dart') throw StateError('Unexpected event');
        return false;
      },
      after: after,
      filter: {'collection': 'browser', 'record_id': 'dart'},
    );
    await http.post(Uri.base.resolve('/report'), body: 'dart-ok');
  } catch (_) {
    await http.post(Uri.base.resolve('/report'), body: 'dart-error');
  } finally {
    client.close();
  }
}
