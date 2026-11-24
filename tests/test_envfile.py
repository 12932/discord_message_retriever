"""The project .env: what it parses, and that the environment always wins over it."""

from discord_message_retriever import envfile, retriever


def test_parse_handles_comments_quotes_and_export(tmp_path):
    path = tmp_path / ".env"
    path.write_text(
        "# a comment\n\nexport A=1\nB = two \nC=\"quoted value\"\nD='single'\nE=\nnot a pair\nF=has=equals\n",
        encoding="utf-8",
    )
    assert envfile.parse(path) == {"A": "1", "B": "two", "C": "quoted value", "D": "single", "E": "", "F": "has=equals"}


def test_parse_of_a_missing_file_is_empty(tmp_path):
    assert envfile.parse(tmp_path / "nope.env") == {}


def test_get_falls_back_to_the_env_file(tmp_path, monkeypatch):
    monkeypatch.setattr(envfile, "ENV_FILE", tmp_path / ".env")
    (tmp_path / ".env").write_text("DISCORD_TOKEN=from-file\n", encoding="utf-8")
    assert envfile.get("DISCORD_TOKEN") == "from-file"


def test_environment_wins_over_the_env_file(tmp_path, monkeypatch):
    monkeypatch.setattr(envfile, "ENV_FILE", tmp_path / ".env")
    (tmp_path / ".env").write_text("DISCORD_TOKEN=from-file\n", encoding="utf-8")
    monkeypatch.setenv("DISCORD_TOKEN", "from-shell")
    assert envfile.get("DISCORD_TOKEN") == "from-shell"


def test_an_empty_placeholder_counts_as_unset(tmp_path, monkeypatch):
    monkeypatch.setattr(envfile, "ENV_FILE", tmp_path / ".env")
    (tmp_path / ".env").write_text("DISCORD_TOKEN=\n", encoding="utf-8")
    assert envfile.get("DISCORD_TOKEN") is None


def test_the_retriever_reads_its_token_from_the_env_file(tmp_path, monkeypatch):
    monkeypatch.setattr(envfile, "ENV_FILE", tmp_path / ".env")
    (tmp_path / ".env").write_text("DISCORD_TOKEN=abc123\n", encoding="utf-8")
    assert retriever.get_auth_token() == "abc123"


def test_tests_never_see_the_real_env_file():
    # conftest points every test at an empty temp location, so a real token can never leak in.
    assert envfile.ENV_FILE != envfile.PROJECT_ROOT / ".env"
    assert envfile.get("DISCORD_TOKEN") is None
