/// RelayDB protocol v1 for Dart and Flutter native and web runtimes.
library;

import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:http/http.dart' as http;
import 'package:web_socket_channel/web_socket_channel.dart';

typedef JsonObject = Map<String, dynamic>;

class ProtocolException implements Exception {
  const ProtocolException(this.code, [this.reason]);
  final String code;
  final String? reason;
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

  String _agentPath(String path) {
    final host = endpoint.host;
    if (endpoint.scheme != 'https' && host != 'localhost' && host != '::1' &&
        !RegExp(r'^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$').hasMatch(host)) {
      throw const ProtocolException('INVALID_ENDPOINT');
    }
    return '/v1/agent/$path';
  }

  Future<JsonObject> capabilities() =>
      _httpRequest('GET', _agentPath('capabilities'), null).timeout(const Duration(seconds: 12));

  Future<JsonObject> callTool(String name, JsonObject arguments) {
    if (!RegExp(r'^relaydb_v1_[a-z0-9_]{1,90}$').hasMatch(name)) {
      throw const ProtocolException('INVALID_ARGUMENTS');
    }
    return _post(_agentPath('tools/$name'), arguments).timeout(const Duration(seconds: 12));
  }

  Future<JsonObject> search(String collection, JsonObject request) async {
    final op = {'op': 'search', 'collection': collection, 'request': request};
    final budget = request['timeout_ms'] ?? 60000;
    if (request['op'] == 'rebuild' && budget is int && budget >= 1 && budget <= 300000) {
      final timeout = Duration(milliseconds: (budget + 2000).clamp(12000, 302000).toInt());
      final message = await _httpRequest('POST', '/v1/command', _request(op, 'request'), timeout);
      return message['result'] as JsonObject;
    }
    return (await command(op)) as JsonObject;
  }

  Future<JsonObject> graphRag(String collection, JsonObject request) async =>
      (await command({'op': 'graph_rag', 'collection': collection, 'request': request})) as JsonObject;

  Future<JsonObject> persistentMemory(String collection, JsonObject request, {String scope = 'private'}) async {
    final op = {'op': 'persistent_memory', 'collection': collection, 'scope': scope, 'request': request};
    if (request['op'] == 'reindex_embedding') {
      final message = await _httpRequest('POST', '/v1/command', _request(op, 'request'), const Duration(seconds: 62));
      return message['result'] as JsonObject;
    }
    return (await command(op)) as JsonObject;
  }

  Future<JsonObject> queryDocuments(String collection, JsonObject query) async =>
      (await command({'op': 'query_documents', 'collection': collection, 'query': query})) as JsonObject;

  Future<JsonObject> graphQuery(String collection, JsonObject query) async =>
      (await command({
        'op': 'graph_query',
        'collection': collection,
        'query': query,
      })) as JsonObject;

  Future<JsonObject> graphMemoryContext(JsonObject query) async =>
      (await command({'op': 'graph_memory_context', 'query': query})) as JsonObject;

  Future<JsonObject> intelligentContext(JsonObject query) async =>
      (await command({'op': 'intelligent_context', 'query': query})) as JsonObject;

  Future<JsonObject> graphTransact(
    String collection,
    List<JsonObject> mutations, {
    String? idempotencyKey,
    String priority = 'realtime',
  }) async => (await command({
    'op': 'graph_transact',
    'collection': collection,
    'mutations': mutations,
    'idempotency_key': idempotencyKey,
    'priority': priority,
  })) as JsonObject;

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

  Future<JsonObject> _post(String path, JsonObject body) => _httpRequest('POST', path, body);

  Future<JsonObject> _httpRequest(String method, String path, JsonObject? body,
      [Duration timeout = const Duration(seconds: 12)]) async {
    final request = http.Request(method, endpoint.resolve(path))
      ..followRedirects = false
      ..headers['authorization'] = 'Bearer $_credential'
      ..headers['content-type'] = 'application/json';
    if (body != null) {
      request.body = jsonEncode(body);
      if (request.bodyBytes.length > 512 * 1024) {
        throw const ProtocolException('FRAME_TOO_LARGE');
      }
    }
    final response =
        await _http.send(request).timeout(timeout);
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
      throw ProtocolException((error?['code'] as String?) ?? 'HTTP_ERROR',
          error?['reason'] is String ? error!['reason'] as String : null);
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
    final error = message['error'] as JsonObject;
    throw ProtocolException(error['code'] as String,
        error['reason'] is String ? error['reason'] as String : null);
  }
  return message;
}

class _HandlerFailure implements Exception {
  const _HandlerFailure(this.error, this.trace);
  final Object error;
  final StackTrace trace;
}
