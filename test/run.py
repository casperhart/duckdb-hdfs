#!/usr/bin/env python3
"""Run SQLLogicTest files through a DuckDB CLI with the extension loaded.

Usage: test/run.py <duckdb cli> <extension> [file.test ...]

DuckDB's own test runner is only published for released versions, and the
extension currently needs an unreleased one. This covers the part of the format
the tests here use: `statement ok|error`, `query` with literal rows, and
`# user:`, which sets HADOOP_USER_NAME for the file. `require` and `require-env`
are ignored. Files run in parallel, each in its own CLI process, so they must not
share HDFS paths.
"""

import concurrent.futures
import os
import pathlib
import queue
import re
import subprocess
import sys
import threading

ROOT = pathlib.Path(__file__).resolve().parent
MARK = "--- end of statement ---"
TIMEOUT = 60


class Session:
    """One CLI process, driven a statement at a time."""

    def __init__(self, cli, extension, user):
        # Under an AI agent the CLI prints a notice and formats errors as JSON.
        env = {k: v for k, v in os.environ.items() if k not in ("AI_AGENT", "CLAUDECODE")}
        env.setdefault("HADOOP_CONF_DIR", str(ROOT / "hdfs-conf"))
        env["HADOOP_USER_NAME"] = user
        self.process = subprocess.Popen(
            [cli, "-unsigned", "-init", "/dev/null", "-batch", "-noheader", "-list", "-separator", "\t",
             "-nullvalue", "NULL"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env=env)
        self.lines = queue.Queue()
        threading.Thread(target=self._pump, daemon=True).start()
        _, error = self.run(f"LOAD '{extension}'")
        if error:
            raise RuntimeError(error)

    def _pump(self):
        for line in self.process.stdout:
            self.lines.put(line.rstrip("\n"))
        self.lines.put(None)

    def run(self, sql):
        """Return (rows, error message or None)."""
        self.process.stdin.write(f"{sql.rstrip().rstrip(';')};\n.print {MARK}\n")
        self.process.stdin.flush()
        output = []
        while (line := self.lines.get(timeout=TIMEOUT)) != MARK:
            if line is None:
                raise RuntimeError("the CLI exited: " + "\n".join(output))
            output.append(line)
        failed = next((i for i, l in enumerate(output) if re.match(r"([\w-]+ )+Error: ", l)), None)
        if failed is not None:
            return [], "\n".join(output[failed:])
        return output, None

    def close(self):
        self.process.stdin.close()
        if (code := self.process.wait(timeout=TIMEOUT)) < 0:
            raise RuntimeError(f"the CLI was killed by signal {-code} on exit")


def parse(path):
    """Yield (line number, header words, sql, expected lines) per test."""
    lines = path.read_text().splitlines()
    i = 0
    while i < len(lines):
        if not lines[i].strip() or lines[i].startswith("#"):
            i += 1
            continue
        start, header, sql, expected = i + 1, lines[i].split(), [], []
        i += 1
        while i < len(lines) and lines[i].strip() and lines[i] != "----":
            sql.append(lines[i])
            i += 1
        if i < len(lines) and lines[i] == "----":
            i += 1
            while i < len(lines) and lines[i].strip():
                expected.append(lines[i])
                i += 1
        yield start, header, "\n".join(sql), expected


def run_file(path, cli, extension):
    user = re.search(r"^# user: (\w+)$", path.read_text(), re.M)
    session = Session(cli, extension, user.group(1) if user else "hadoop")
    checks, failures = 0, []
    try:
        for line, header, sql, expected in parse(path):
            kind = header[0]
            if kind in ("require", "require-env"):
                continue
            if kind not in ("statement", "query"):
                raise ValueError(f"{path}:{line}: unsupported directive {kind!r}")
            checks += 1
            rows, error = session.run(sql)
            if header[:2] == ["statement", "error"]:
                if error is None:
                    failures.append((line, sql, "expected an error, got none"))
                elif "\n".join(expected) not in error:
                    failures.append((line, sql, f"expected error {expected}, got: {error}"))
            elif error:
                failures.append((line, sql, error))
            elif kind == "query" and rows != expected:
                failures.append((line, sql, f"expected {expected}\n       got {rows}"))
    finally:
        session.close()
    return checks, failures


def main():
    if len(sys.argv) < 3:
        sys.exit(__doc__)
    cli, extension = sys.argv[1], os.path.abspath(sys.argv[2])
    files = [pathlib.Path(f) for f in sys.argv[3:]] or sorted((ROOT / "sql").glob("*.test"))
    failed = False
    with concurrent.futures.ThreadPoolExecutor() as pool:
        for path, (checks, failures) in zip(files, pool.map(lambda f: run_file(f, cli, extension), files)):
            print(f"{'FAIL' if failures else 'ok  '} {path.name}: {checks - len(failures)}/{checks} checks passed")
            for line, sql, message in failures:
                print(f"  {path}:{line}\n    {sql}\n    {message}")
            failed |= bool(failures) or not checks
    sys.exit(failed)


if __name__ == "__main__":
    main()
