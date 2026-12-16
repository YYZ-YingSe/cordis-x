"""Protobuf generation primitives. All source and destination paths are supplied."""
import base64
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path


def protoc(arguments, **kwargs):
    return subprocess.run([os.environ.get("PROTOC", "protoc"), *map(str, arguments)],
                          check=True, **kwargs)


def write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)


def messages(sources, inputs, language, output):
    output.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as temporary:
        options = []
        environment = os.environ.copy()
        if language == "es":
            plugin = os.environ.get("CORDIS_PROTOC_GEN_ES") or shutil.which("protoc-gen-es")
            if not plugin:
                raise RuntimeError("Provide protoc-gen-es on PATH or CORDIS_PROTOC_GEN_ES")
            options = ["--es_opt=target=ts,import_extension=ts"]
            if os.name == "nt" and Path(plugin).suffix.lower() in (".cmd", ".bat"):
                # protoc invokes cmd.exe only for PATH lookup, not --plugin=FILE.
                # Forward to the original npm script so its relative imports work.
                Path(temporary, "protoc-gen-es.cmd").write_text(
                    '@echo off\n@setlocal DisableDelayedExpansion\n@"%CORDIS_PROTOC_ES_SCRIPT%"\n')
                environment["CORDIS_PROTOC_ES_SCRIPT"] = str(Path(plugin).resolve())
                environment["PATH"] = temporary + os.pathsep + environment.get("PATH", "")
            else:
                options.append(f"--plugin=protoc-gen-es={plugin}")
        protoc(["-I", sources, f"--{language}_out={output}", *options, *inputs], env=environment)


def schema(sources, output):
    # The official descriptor implementation retains custom option fields.
    from google.protobuf import descriptor_pb2
    with tempfile.TemporaryDirectory() as directory:
        descriptor = Path(directory) / "runtime.pb"
        protoc(["-I", sources, "--include_imports", f"--descriptor_set_out={descriptor}", "runtime.proto"])
        files = descriptor_pb2.FileDescriptorSet.FromString(descriptor.read_bytes())
        compact = descriptor_pb2.FileDescriptorSet()
        for file in files.file:
            if not file.name.startswith("google/protobuf/"):
                compact.file.add().CopyFrom(file)
        encoded = base64.b64encode(compact.SerializeToString()).decode()
    # Only direct standard imports of runtime.proto provide business roots.
    # Transitive imports such as descriptor.proto supply metadata only.
    by_name = {file.name: file for file in files.file}
    roots = {name: [f"{by_name[name].package}.{message.name}"
                    for message in by_name[name].message_type]
             for name in by_name["runtime.proto"].dependency if name.startswith("google/protobuf/")}
    write(output / "resources/schema.base64", encoded + "\n")
    write(output / "resources/standard_data.rs", "// @generated\n&[\n" +
          "".join(f'    ("{name}", &{json.dumps(messages)}),\n' for name, messages in roots.items()) +
          "]\n")
    write(output / "cpp/cordis/runtime_schema.hpp",
          "// @generated\n#pragma once\n#include <string_view>\nnamespace cordis::contract {\n"
          "inline constexpr const char* runtime_schema = " + json.dumps(encoded) + ";\n"
          "inline constexpr std::string_view standard_data[] = {\n" +
          "".join(f'    "{name}",\n' for names in roots.values() for name in names) + "};\n}\n")
    return encoded, roots
