/// RelayDB protocol v1 for Dart and Flutter native and web runtimes.
library;

import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:http/http.dart' as http;
import 'package:web_socket_channel/web_socket_channel.dart';

typedef JsonObject = Map<String, dynamic>;

class ProtocolException implements Exception {
  const ProtocolException(this.code);
  final String code;
  @override
  String toString() => 'RelayDB: $code';
}

class RelayClient {
  RelayClient(this.endpoint, this._credential, {http.Client? httpClient})
      : _http = httpClient ?? http.Client(),
        _ownsHttp = httpClient == null {
    if (!['http', 'https'].contains(endpoint.scheme) ||
        !endpoint.hasAuthority ||
        endpoint.userInfo.isNotEmpty) {
      throw ArgumentError.value(endpoint, 'endpoint', 'Expected HTTP(S)');
    }
  }

  final Uri endpoint;
  final String _credential;
  final http.Client _http;
  final bool _ownsHttp;

  void close() {
    if (_ownsHttp) _http.close();
  }

  Future<Object?> command(JsonObject command) async {
    final message = await _post('/v1/command', _request(command, 'request'));
    return message['result'];
  }

  Future<JsonObject> subscribe(
    FutureOr<bool> Function(JsonObject page) handler, {
    JsonObject? after,
    JsonObject filter = const {},
    int retries = 4,
  }) async {
    var cursor = after ?? (await command({'op': 'event_head'})) as JsonObject;
    var attempts = 0;
    while (true) {
      WebSocketChannel? channel;
      StreamIterator<dynamic>? messages;
      try {
        final ticket = (await _post('/v1/ws-ticket', {}))['ticket'] as String;
        final socketUri = endpoint.resolve('/v1/ws').replace(
              scheme: endpoint.scheme == 'https' ? 'wss' : 'ws',
            );
        channel = WebSocketChannel.connect(
          socketUri,
          protocols: ['relaydb.v1', 'ticket.$ticket'],
        );
        messages = StreamIterator(channel.stream);
        await channel.ready.timeout(const Duration(seconds: 8));
        if (channel.protocol != 'relaydb.v1') {
          throw const ProtocolException('INVALID_SUBPROTOCOL');
        }
        channel.sink.add(jsonEncode(_request({
          'op': 'subscribe',
          'after': cursor,
          'filter': filter,
        }, 'subscribe')));
        while (await messages.moveNext()) {
          final message = _decode(messages.current);
          if (message['type'] == 'events') {
            final page = message['page'] as JsonObject;
            final bool keepGoing;
            try {
              keepGoing = await handler(page);
            } catch (error, trace) {
              throw _HandlerFailure(error, trace);
            }
            cursor = page['cursor'] as JsonObject;
            attempts = 0;
            if (!keepGoing) return cursor;
          }
        }
        throw WebSocketChannelException('RelayDB connection closed');
      } on _HandlerFailure catch (failure) {
        Error.throwWithStackTrace(failure.error, failure.trace);
      } on ProtocolException {
        rethrow;
      } on Exception {
        if (attempts >= retries) rethrow;
        final delay = (100 * (1 << attempts.clamp(0, 4))).clamp(0, 2000);
        attempts++;
        await Future<void>.delayed(Duration(milliseconds: delay));
      } finally {
        await messages?.cancel();
        await channel?.sink.close().timeout(
              const Duration(seconds: 2),
              onTimeout: () {},
            );
      }
    }
  }

  Future<JsonObject> _post(String path, JsonObject body) async {
    final request = http.Request('POST', endpoint.resolve(path))
      ..followRedirects = false
      ..headers['authorization'] = 'Bearer $_credential'
      ..headers['content-type'] = 'application/json'
      ..body = jsonEncode(body);
    final response =
        await _http.send(request).timeout(const Duration(seconds: 12));
    final data = BytesBuilder(copy: false);
    await for (final chunk
        in response.stream.timeout(const Duration(seconds: 12))) {
      if (data.length + chunk.length > 512 * 1024) {
        throw const ProtocolException('FRAME_TOO_LARGE');
      }
      data.add(chunk);
    }
    final message = _decode(utf8.decode(data.takeBytes()));
    if (response.statusCode >= 400) {
      final error = message['error'] as JsonObject?;
      throw ProtocolException((error?['code'] as String?) ?? 'HTTP_ERROR');
    }
    return message;
  }
}

JsonObject _request(JsonObject command, String id) => {
      'version': 1,
      'request_id': id,
      'command': command,
    };

JsonObject _decode(dynamic frame) {
  if (frame is! String) throw const ProtocolException('INVALID_FRAME');
  final message = jsonDecode(frame) as JsonObject;
  if (message['type'] == 'error' || message['type'] == 'subscription_error') {
    throw ProtocolException((message['error'] as JsonObject)['code'] as String);
  }
  return message;
}

class _HandlerFailure implements Exception {
  const _HandlerFailure(this.error, this.trace);
  final Object error;
  final StackTrace trace;
}
