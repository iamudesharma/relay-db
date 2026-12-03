import 'dart:ffi';

import 'package:ffi/ffi.dart';

const _asset = 'package:relaydb_native/src/bindings.dart';

@Native<Uint32 Function()>(
  symbol: 'relaydb_native_abi_version',
  assetId: _asset,
)
external int abiVersion();

@Native<Pointer<Utf8> Function(Pointer<Utf8>, Size)>(
  symbol: 'relaydb_native_open',
  assetId: _asset,
)
external Pointer<Utf8> open(Pointer<Utf8> data, int length);

@Native<Pointer<Utf8> Function(Uint32, Pointer<Utf8>, Size)>(
  symbol: 'relaydb_native_request',
  assetId: _asset,
)
external Pointer<Utf8> request(int client, Pointer<Utf8> data, int length);

@Native<Void Function(Uint32)>(symbol: 'relaydb_native_close', assetId: _asset)
external void close(int client);

@Native<Void Function(Pointer<Utf8>)>(
  symbol: 'relaydb_native_free_response',
  assetId: _asset,
)
external void freeResponse(Pointer<Utf8> response);
