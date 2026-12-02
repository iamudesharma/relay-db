import 'dart:async';
import 'dart:io';

import 'package:relaydb_native/relaydb_native.dart';

void check(bool passed, String message) {
  if (!passed) throw StateError(message);
}

Future<void> expectError(
  Future<Object?> operation,
  String code, [
  int status = 0,
]) async {
  try {
    await operation;
    throw StateError('Expected $code');
  } on NativeError catch (error) {
    check(
      error.code == code && error.status == status,
      'Expected $status $code, received $error',
    );
  }
}

Future<void> main() async {
  final endpoint = Platform.environment['RELAYDB_URL']!;
  final credential = Platform.environment['RELAYDB_API_KEY']!;
  final client = await NativeAgentClient.open(endpoint, credential);
  const get = 'relaydb_v1_record_get';
  const mutate = 'relaydb_v1_record_mutate';
  const args = {'collection': 'knowledge', 'id': 'txn-1'};
  try {
    final capabilities = await client.capabilities();
    check(capabilities['backend'] == 'sqlite', 'Expected SQLite');
    final names = (capabilities['tools'] as List).map((tool) => tool['name']);
    check(names.contains(get) && !names.contains(mutate), 'Wrong scope');
    final results = await Future.wait([
      client.callTool(get, args),
      client.callTool(get, args),
    ]);
    for (final result in results) {
      check(result['result']['body']['epoch'] == 1, 'Wrong record');
      check(result['evidence'][0]['id'] == 'txn-1', 'Missing evidence');
      check(result.containsKey('consistency'), 'Missing consistency');
    }
    await expectError(client.callTool(mutate, {}), 'FORBIDDEN', 403);
    final invalid = await NativeAgentClient.open(endpoint, 'invalid');
    try {
      await expectError(invalid.capabilities(), 'UNAUTHORIZED', 401);
    } finally {
      invalid.close();
    }
    await expectError(
      NativeAgentClient.open('http://example.invalid', credential),
      'INVALID_ENDPOINT',
    );
  } finally {
    client.close();
    client.close();
  }
  await expectError(client.capabilities(), 'CLIENT_CLOSED');
  stdout.writeln('Dart Rust SDK passed scoped SQLite smoke test');
}
