import 'dart:io';

import 'package:code_assets/code_assets.dart';
import 'package:hooks/hooks.dart';

void main(List<String> args) async {
  await build(args, (input, output) async {
    if (!input.config.buildCodeAssets) return;
    final target = input.config.code;
    if (target.targetOS != OS.macOS ||
        target.targetArchitecture != Architecture.arm64) {
      throw UnsupportedError('RelayDB native bindings target macOS arm64.');
    }
    final library = input.packageRoot.resolve('native/librelaydb_native.dylib');
    if (!await File.fromUri(library).exists()) {
      throw StateError(
        'Use the macOS RelayDB SDK package with its Rust library.',
      );
    }
    output.dependencies.add(library);
    output.assets.code.add(
      CodeAsset(
        package: input.packageName,
        name: 'src/bindings.dart',
        linkMode: DynamicLoadingBundled(),
        file: library,
      ),
    );
  });
}
