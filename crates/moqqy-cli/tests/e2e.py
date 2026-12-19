"""Exercise the built CLI and relay as external processes on loopback."""

import os
from pathlib import Path
import re
import subprocess as sp
import tempfile
import unittest

BIN = Path(os.environ.get("CARGO_TARGET_DIR", "target")).resolve() / "debug"
CLI = BIN / "moqqy"
if os.environ.get("MOQQY_TEST_SERVICE_BINS"):
    PUBLISH = [BIN / "moqqy-pub"]
    SUBSCRIBE = [BIN / "moqqy-sub"]
else:
    PUBLISH = [CLI, "publish"]
    SUBSCRIBE = [CLI, "subscribe"]
RELAY = BIN / "moqqy-relay"
FFMPEG = ["ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-xerror"]


def run(*args, data=None):
    result = sp.run(args, input=data, capture_output=True, timeout=20)
    if result.returncode:
        raise AssertionError(result.stderr.decode(errors="replace"))
    return result.stdout


def stop(process):
    if process.poll() is None:
        process.kill()
    process.wait(timeout=5)
    for pipe in (process.stdin, process.stdout, process.stderr):
        if pipe:
            pipe.close()


class StreamTest(unittest.TestCase):
    backend = None

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        ca = self.folder / "ca.pem"
        relay = sp.Popen(
            [RELAY, "--listen", "127.0.0.1:0", "--ca-out", ca, "--seconds", "40"],
            stderr=sp.PIPE,
        )
        self.addCleanup(stop, relay)
        line = next((line for line in relay.stderr if b"listening on" in line), b"")
        match = re.search(rb"127\.0\.0\.1:(\d+)", line)
        self.assertIsNotNone(match, line)
        self.port = match[1].decode()
        self.options = ["--ca", ca, "--namespace", "test/av", "--track", "mux",
                        "--idle-timeout", "7"]
        if self.backend:
            self.options.extend(["--backend", self.backend])

    def receive(self, scheme, *args):
        process = sp.Popen(
            [*SUBSCRIBE, f"{scheme}://localhost:{self.port}/", *self.options, *args],
            stdout=sp.PIPE, stderr=sp.PIPE,
        )
        self.addCleanup(stop, process)
        return process

    def publish(self, scheme, *args, data=None):
        return run(*PUBLISH, f"{scheme}://localhost:{self.port}/",
                   *self.options, "--chunk-size", "1024", "--drain-ms", "500",
                   *args, data=data)

    def test_ffmpeg_over_pipes(self):
        # More than one group, with both audio and video in the same stream.
        media = run(*FFMPEG, "-f", "lavfi", "-i", "testsrc2=size=160x120:rate=25",
                    "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000",
                    "-t", "2", "-c:v", "mpeg2video", "-c:a", "mp2", "-f", "mpegts", "pipe:1")
        self.assertGreater(len(media), 128 * 1024)
        sub = self.receive("https")
        self.assertEqual(self.publish("moqt", data=media), b"")
        received, errors = sub.communicate(timeout=15)
        self.assertEqual(sub.returncode, 0, errors)
        self.assertEqual(received, media)
        frames = run(*FFMPEG, "-i", "pipe:0", "-map", "0:v", "-map", "0:a",
                     "-f", "framemd5", "pipe:1", data=received)
        self.assertRegex(frames, rb"(?m)^0,")
        self.assertRegex(frames, rb"(?m)^1,")

    def test_file_round_trip(self):
        src = self.folder / "input.bin"
        dest = self.folder / "output.bin"
        src.write_bytes(bytes(range(256)) * 8192)
        sub = self.receive("moqt", "--output", dest)
        self.publish("https", "--input", src, "--priority", "42")
        out, errors = sub.communicate(timeout=15)
        self.assertEqual(sub.returncode, 0, errors)
        self.assertEqual(out, b"")
        self.assertEqual(src.read_bytes(), dest.read_bytes())

    def test_empty_input(self):
        sub = self.receive("moqt")
        self.publish("moqt", data=b"")
        out, errors = sub.communicate(timeout=15)
        self.assertEqual(sub.returncode, 0, errors)
        self.assertEqual(out, b"")

    def test_missing_publisher(self):
        sub = self.receive("moqt", "--wait-seconds", "0")
        out, errors = sub.communicate(timeout=10)
        self.assertNotEqual(sub.returncode, 0)
        self.assertIn(b"no publisher", errors)
        self.assertEqual(out, b"")


if __name__ == "__main__":
    backends = os.environ.get("MOQQY_TEST_BACKENDS", "").split(",")
    suite = unittest.TestSuite()
    for backend in backends:
        tests = unittest.defaultTestLoader.loadTestsFromTestCase(StreamTest)
        for test in tests:
            test.backend = backend
        suite.addTests(tests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    raise SystemExit(not result.wasSuccessful())
