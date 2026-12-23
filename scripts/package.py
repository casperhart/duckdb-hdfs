#!/usr/bin/env python3
"""Turn the compiled library into a loadable DuckDB extension.

Usage: scripts/package.py <library> <duckdb cli> <output>

Appends the 512-byte footer DuckDB checks before loading: eight 32-byte fields
in reverse order, then room for a signature. The platform and version come from
the CLI itself, since an extension on the unstable C API only loads into the
exact DuckDB build it was made for.
"""

import pathlib
import subprocess
import sys
import tomllib

# A WebAssembly custom section header, which DuckDB expects on every platform.
SECTION = b"\x00\x93\x04\x10duckdb_signature\x80\x04"


def main(library, cli, output):
    platform, version = subprocess.run(
        [cli, "-init", "/dev/null", "-noheader", "-list", "-c",
         "PRAGMA platform; SELECT library_version FROM pragma_version()"],
        check=True, capture_output=True, text=True).stdout.split()
    manifest = pathlib.Path(__file__).parent.parent / "Cargo.toml"
    extension_version = "v" + tomllib.loads(manifest.read_text())["package"]["version"]

    fields = ["4", platform, version, extension_version, "C_STRUCT_UNSTABLE", "", "", ""]
    footer = b"".join(f.encode().ljust(32, b"\0") for f in reversed(fields))
    output = pathlib.Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(pathlib.Path(library).read_bytes() + SECTION + footer + bytes(256))
    print(f"{output} ({extension_version}, DuckDB {version}, {platform})")


if __name__ == "__main__":
    main(*sys.argv[1:])
