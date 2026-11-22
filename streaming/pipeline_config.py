"""Pipeline configuration: config/pipeline.toml (tomllib), PG_DSN, then command-line options.

Precedence, lowest to highest: built-in defaults < config file < PG_DSN (for the DSN only)
< command-line options."""
import os
import tomllib
from pathlib import Path

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parent.parent / "config" / "pipeline.toml"

# Flat option name -> (section, key) in the TOML file.
CONFIG_KEYS: dict[str, tuple[str, str]] = {
    "bootstrap": ("kafka", "bootstrap"),
    "topic": ("kafka", "topic"),
    "starting_offsets": ("kafka", "starting_offsets"),
    "max_offsets": ("kafka", "max_offsets_per_trigger"),
    "trigger": ("streaming", "trigger"),
    "watermark": ("streaming", "watermark"),
    "windows": ("streaming", "windows"),
    "checkpoint_root": ("streaming", "checkpoint_root"),
    "dsn": ("database", "dsn"),
}

BUILTIN_DEFAULTS: dict[str, object] = {
    "bootstrap": "localhost:9092",
    "topic": "trades",
    "starting_offsets": "earliest",
    "max_offsets": 50000,
    "trigger": "5 seconds",
    "watermark": "10 seconds",
    "windows": ["1s", "1m"],
    "checkpoint_root": "checkpoints",
    "dsn": "host=localhost port=5432 dbname=market user=pipeline password=pipeline",
}


def load_config(path: str | Path | None = None,
                environ: dict[str, str] | None = None) -> dict[str, object]:
    """Return the flat option defaults: built-in values, overridden by the TOML file
    (if it exists; an explicitly given path must exist), then by PG_DSN.
    Unknown sections or keys in the file raise ValueError (catches typos)."""
    environ = os.environ if environ is None else environ
    values = dict(BUILTIN_DEFAULTS)
    config_path = Path(path) if path is not None else DEFAULT_CONFIG_PATH
    if path is not None or config_path.exists():
        with open(config_path, "rb") as f:
            data = tomllib.load(f)
        known = set(CONFIG_KEYS.values())
        unknown = [f"{section}.{key}" for section, table in data.items()
                   for key in (table if isinstance(table, dict) else {None: None})
                   if (section, key) not in known]
        if unknown:
            raise ValueError(f"{config_path}: unknown option(s) {unknown}")
        for option, (section, key) in CONFIG_KEYS.items():
            if key in data.get(section, {}):
                values[option] = data[section][key]
    if environ.get("PG_DSN"):
        values["dsn"] = environ["PG_DSN"]
    return values
