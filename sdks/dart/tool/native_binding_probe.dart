// Feasibility check for Flutter native hosts using the same dart:ffi runtime.
import 'dart:convert';
import 'dart:ffi';
import 'dart:io';

typedef _Request = Pointer<Uint8> Function(Pointer<Uint8>, IntPtr);
typedef _Release = Void Function(Pointer<Uint8>);
typedef _Allocate = Pointer<Uint8> Function(IntPtr);
typedef _RequestDart = Pointer<Uint8> Function(Pointer<Uint8>, int);
typedef _AllocateDart = Pointer<Uint8> Function(int);

String invokeNativeProbe(String library, String payload) {
  final shim = DynamicLibrary.open(library);
  final allocator = DynamicLibrary.process();
  final allocate = allocator.lookupFunction<_Allocate, _AllocateDart>('malloc');
  final freeInput = allocator
      .lookupFunction<_Release, void Function(Pointer<Uint8>)>('free');
  final request = shim.lookupFunction<_Request, _RequestDart>(
    'relaydb_probe_json',
  );
  final freeOutput = shim
      .lookupFunction<_Release, void Function(Pointer<Uint8>)>(
        'relaydb_probe_free',
      );
  final data = utf8.encode(payload);
  final buffer = allocate(data.length);
  if (buffer == nullptr) throw StateError('allocation failed');
  try {
    buffer.asTypedList(data.length).setAll(0, data);
    final result = request(buffer, data.length);
    if (result == nullptr) throw StateError('native call failed');
    try {
      const maxReply = 512 * 1024 + 4096;
      var length = 0;
      while (length < maxReply && (result + length).value != 0) {
        length++;
      }
      if (length == maxReply) throw StateError('response too large');
      return utf8.decode(result.asTypedList(length));
    } finally {
      freeOutput(result);
    }
  } finally {
    freeInput(buffer);
  }
}

void main(List<String> arguments) {
  final response = invokeNativeProbe(arguments.single, stdin.readLineSync()!);
  stdout.writeln(jsonEncode(jsonDecode(response)));
}
