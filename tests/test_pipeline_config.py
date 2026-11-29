"""Configuration precedence: built-in defaults < config file < PG_DSN < command line."""
import pytest

from bars_job import parse_args
from pipeline_config import BUILTIN_DEFAULTS, DEFAULT_CONFIG_PATH, load_config


def test_repository_config_matches_builtin_defaults():
    """config/pipeline.toml and the built-in defaults stay equal."""
    # The committed file documents the defaults; both must stay in sync.
    assert DEFAULT_CONFIG_PATH.exists()
    assert load_config(DEFAULT_CONFIG_PATH, environ={}) == BUILTIN_DEFAULTS


def test_file_values_override_defaults(tmp_path):
    """Values in a config file replace the defaults; others are kept."""
    path = tmp_path / "custom.toml"
    path.write_text('[kafka]\nmax_offsets_per_trigger = 500000\n'
                    '[streaming]\ntrigger = "1 second"\nwindows = ["1m"]\n')
    values = load_config(path, environ={})

    assert values["max_offsets"] == 500000
    assert values["trigger"] == "1 second"
    assert values["windows"] == ["1m"]
    assert values["watermark"] == BUILTIN_DEFAULTS["watermark"]   # not in the file


def test_unknown_key_is_an_error(tmp_path):
    """A misspelled key in the config file is an error."""
    path = tmp_path / "typo.toml"
    path.write_text('[kafka]\nmax_offset_per_trigger = 1\n')

    with pytest.raises(ValueError, match="kafka.max_offset_per_trigger"):
        load_config(path, environ={})


def test_pg_dsn_overrides_file(tmp_path):
    """PG_DSN in the environment replaces the DSN of the file."""
    path = tmp_path / "custom.toml"
    path.write_text('[database]\ndsn = "host=file"\n')

    assert load_config(path, environ={})["dsn"] == "host=file"
    assert load_config(path, environ={"PG_DSN": "host=env"})["dsn"] == "host=env"


def test_explicit_missing_file_is_an_error(tmp_path):
    """A config path given explicitly must exist."""
    with pytest.raises(FileNotFoundError):
        load_config(tmp_path / "missing.toml", environ={})


def test_command_line_overrides_file(tmp_path, monkeypatch):
    """Precedence: command line over file over built-in defaults."""
    monkeypatch.delenv("PG_DSN", raising=False)
    path = tmp_path / "custom.toml"
    path.write_text('[kafka]\nmax_offsets_per_trigger = 500000\n'
                    '[streaming]\ntrigger = "1 second"\n')

    args = parse_args(["--config", str(path), "--trigger", "2 seconds", "--dsn", "host=cli"])
    assert args.trigger == "2 seconds"          # command line
    assert args.max_offsets == 500000           # file
    assert args.watermark == "10 seconds"       # built-in default
    assert args.dsn == "host=cli"

    monkeypatch.setenv("PG_DSN", "host=env")
    assert parse_args(["--config", str(path)]).dsn == "host=env"


def test_unknown_window_label_in_file_is_rejected(tmp_path):
    """A window label other than 1s or 1m in the file is refused."""
    path = tmp_path / "custom.toml"
    path.write_text('[streaming]\nwindows = ["5m"]\n')

    with pytest.raises(SystemExit):
        parse_args(["--config", str(path)])
