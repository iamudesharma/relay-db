import 'dart:io';

import 'package:relaydb_client/relaydb_client.dart';

Future<void> main() async {
  final client = RelayClient(
    Uri.parse(Platform.environment['RELAYDB_ENDPOINT']!),
    Platform.environment['RELAYDB_API_KEY']!,
  );
  try {
    final cursor = await client.command({'op': 'event_head'}) as JsonObject;
    stdout.writeln('READY');
    await client.subscribe(
      (page) {
        var keepGoing = true;
        for (final event in page['events'] as List<dynamic>) {
          final id = (event as JsonObject)['record_id'];
          stdout.writeln(id);
          if (id == 'after-restart') keepGoing = false;
        }
        return keepGoing;
      },
      after: cursor,
      filter: {'collection': 'interop'},
      retries: 8,
    );
  } finally {
    client.close();
  }
}
