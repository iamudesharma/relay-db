"""Include the packaged Rust library when building a native macOS wheel."""

import os
from pathlib import Path

from hatchling.builders.hooks.plugin.interface import BuildHookInterface


class CustomBuildHook(BuildHookInterface):
    def initialize(self, version, build_data):
        library = os.environ.get("RELAYDB_PYTHON_NATIVE_LIBRARY")
        if library:
            library = Path(library)
            if not library.is_absolute() or not library.is_file():
                raise ValueError("RELAYDB_PYTHON_NATIVE_LIBRARY must point to a built absolute path")
            build_data["pure_python"] = False
            build_data["tag"] = "py3-none-macosx_11_0_arm64"
            build_data["force_include"][str(library)] = "relaydb/_native/librelaydb_native.dylib"
