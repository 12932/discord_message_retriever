"""What every console script shares: output that survives being redirected."""

import io
import os
import subprocess
import sys
import textwrap

from discord_message_retriever import cli

# A progress bar's blocks, a CJK channel name, an emoji username: none of it is cp1252.
UNENCODABLE = "█▉ 日本語 🐀"


def cp1252_stream():
    return io.TextIOWrapper(io.BytesIO(), encoding="cp1252", newline="\n")  # no \r\n on Windows


def written(stream):
    stream.flush()
    return stream.buffer.getvalue()


def test_a_cp1252_stdout_and_stderr_are_switched_to_utf8(monkeypatch):
    out, err = cp1252_stream(), cp1252_stream()
    monkeypatch.setattr(sys, "stdout", out)
    monkeypatch.setattr(sys, "stderr", err)

    def main():
        print(UNENCODABLE)
        print(UNENCODABLE, file=sys.stderr)

    cli.entry_point(main)()
    assert written(out).decode("utf-8") == f"{UNENCODABLE}\n"
    assert written(err).decode("utf-8") == f"{UNENCODABLE}\n"


def test_a_stream_that_is_already_utf8_is_left_alone(monkeypatch):
    stream = io.TextIOWrapper(io.BytesIO(), encoding="utf-8", errors="strict")
    monkeypatch.setattr(sys, "stdout", stream)
    cli.use_utf8_output()
    assert (stream.encoding, stream.errors) == ("utf-8", "strict")


def test_a_stream_without_reconfigure_is_not_an_error(monkeypatch):
    """Test harnesses and embedders swap in plain StringIO; that must not break startup."""
    stream = io.StringIO()
    monkeypatch.setattr(sys, "stdout", stream)
    cli.use_utf8_output()
    print(UNENCODABLE)
    assert stream.getvalue() == f"{UNENCODABLE}\n"


def test_a_progress_bar_survives_output_redirected_to_a_cp1252_file(tmp_path):
    """The original failure, end to end: a top-up run as `... > run.log` on Windows died with
    UnicodeEncodeError on its first alive_bar. PYTHONIOENCODING forces the same encoding on
    any platform, and the output really goes to a file, as it did there."""
    script = textwrap.dedent(
        f"""
        from alive_progress import alive_bar
        from loguru import logger
        from discord_message_retriever.cli import entry_point

        @entry_point
        def main():
            logger.info({UNENCODABLE!r})
            with alive_bar(total=3, title="Checking") as bar:
                for _ in range(3):
                    bar()
            print("done")

        main()
        """
    )
    env = {**os.environ, "PYTHONIOENCODING": "cp1252", "PYTHONUTF8": "0"}
    log = tmp_path / "run.log"
    with log.open("wb") as fh:
        result = subprocess.run([sys.executable, "-c", script], stdout=fh, stderr=subprocess.STDOUT, env=env, timeout=60)
    output = log.read_bytes().decode("utf-8")
    assert result.returncode == 0, output
    assert "UnicodeEncodeError" not in output
    assert UNENCODABLE in output
    assert "done" in output
