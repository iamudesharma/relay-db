/// Rust transport for the RelayDB scoped API on macOS arm64.
library;

import 'dart:convert';
import 'dart:ffi';
import 'dart:isolate';

import 'package:ffi/ffi.dart';

import 'src/bindings.dart' as native;

/// A scoped API or native transport failure. Local failures have status zero.
final class NativeError implements Exception {
  const NativeError(this.code, [this.status = 0]);

  final String code;
  final int status;

  @override
  String toString() => 'RelayDB NativeError($status, $code)';
}

Map<String, dynamic> _invoke(
  Pointer<Utf8> Function(Pointer<Utf8>, int) send,
  Map<String, dynamic> payload,
) {
  final String json;
  try {
    json = jsonEncode(payload);
  } on JsonUnsupportedObjectError {
    throw const NativeError('INVALID_ARGUMENTS');
  }
  final data = json.toNativeUtf8();
  try {
    final response = send(data, data.length);
    if (response == nullptr) throw const NativeError('BRIDGE_FAILURE');
    try {
      final body = jsonDecode(response.toDartString()) as Map<String, dynamic>;
      if (body['error'] case {'code': String code, 'status': int status}) {
        throw NativeError(code, status);
      }
      return body['value'] as Map<String, dynamic>;
    } finally {
      native.freeResponse(response);
    }
  } finally {
    malloc.free(data);
  }
}

/// Reuses one scoped Rust HTTP session and calls it from worker isolates.
final class NativeAgentClient {
  NativeAgentClient._(this._id) {
    _finalizer.attach(this, _id, detach: this);
  }

  static final Finalizer<int> _finalizer = Finalizer<int>(native.close);
  final int _id;

  static Future<NativeAgentClient> open(
    String endpoint,
    String credential, {
    int timeoutMs = 12000,
  }) async {
    final id = await Isolate.run(() {
      if (native.abiVersion() != 1) {
        throw const NativeError('INCOMPATIBLE_NATIVE_ABI');
      }
      return _invoke(native.open, {
            'endpoint': endpoint,
            'credential': credential,
            'timeout_ms': timeoutMs,
          })['client']
          as int;
    });
    return NativeAgentClient._(id);
  }

  /// Releases the session. Already admitted requests may finish.
  void close() {
    _finalizer.detach(this);
    native.close(_id);
  }

  Future<Map<String, dynamic>> _request(Map<String, dynamic> payload) {
    final id = _id;
    return Isolate.run(
      () => _invoke((data, size) => native.request(id, data, size), payload),
    );
  }

  /// Discovers tools available to this credential.
  Future<Map<String, dynamic>> capabilities() =>
      _request({'op': 'capabilities'});

  /// Returns the result envelope including evidence, consistency and cursor.
  Future<Map<String, dynamic>> callTool(
    String name,
    Map<String, dynamic> arguments,
  ) => _request({'op': 'call', 'tool': name, 'arguments': arguments});
}
