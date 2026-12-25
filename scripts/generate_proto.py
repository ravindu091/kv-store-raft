"""Compile proto/kv.proto into Python gRPC stubs under proto/."""

from __future__ import annotations

import pathlib
import sys


def main() -> int:
    from grpc_tools import protoc

    repo_root = pathlib.Path(__file__).resolve().parent.parent
    proto_file = repo_root / "proto" / "kv.proto"
    if not proto_file.exists():
        print(f"Proto file not found: {proto_file}", file=sys.stderr)
        return 1

    args = [
        "grpc_tools.protoc",
        f"-I{repo_root}",
        f"--python_out={repo_root}",
        f"--grpc_python_out={repo_root}",
        str(proto_file),
    ]
    rc = protoc.main(args)
    if rc != 0:
        print(f"protoc failed with exit code {rc}", file=sys.stderr)
        return rc

    grpc_file = repo_root / "proto" / "kv_pb2_grpc.py"
    text = grpc_file.read_text(encoding="utf-8")
    target = "from proto import kv_pb2 as proto_dot_kv__pb2"
    if target not in text:
        text = text.replace(
            "import kv_pb2 as proto_dot_kv__pb2",
            target,
        )
        grpc_file.write_text(text, encoding="utf-8")

    print(f"Generated stubs from {proto_file}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
