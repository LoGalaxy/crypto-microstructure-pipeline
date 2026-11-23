"""Checks on the shell scripts and the Compose file used locally and on the cloud VM."""
import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = sorted(p for p in ROOT.glob("*/**/*.sh") if ".venv" not in p.parts)

ROWS = ("1,10.0,0.5,100,102,1793491200447286,True,True\n"
        "2,10.1,0.2,103,103,1793491201000000,False,True\n"
        "3,10.2,0.1,104,104,1793577598999244,True,True\n")
HEADER = "agg_trade_id,price,quantity,first_trade_id,last_trade_id,transact_time,is_buyer_maker,is_best_match\n"


@pytest.mark.parametrize("script", SCRIPTS, ids=lambda p: str(p.relative_to(ROOT)))
def test_shell_scripts_parse_and_are_executable(script):
    """Every script is valid bash and can be run directly."""
    subprocess.run(["bash", "-n", str(script)], check=True)
    assert os.access(script, os.X_OK), f"{script} is not executable"


def test_compose_publishes_ports_on_loopback_only():
    """On a VM, a port published on 0.0.0.0 would expose Kafka, the database and Grafana
    (default passwords) to the network; every published port is bound to 127.0.0.1."""
    text = (ROOT / "infra" / "docker-compose.yml").read_text()
    ports = re.findall(r'^\s*-\s*"([^"]+)"', text.split("volumes:\n  timescale-data")[0], re.M)
    published = [p for p in ports if re.fullmatch(r"[\d.]*:?\d+:\d+", p)]
    assert len(published) == 3
    assert all(p.startswith("127.0.0.1:") for p in published), published


@pytest.mark.parametrize("header", [False, True], ids=["no header", "header"])
def test_inspect_csv_counts_every_trade_row(tmp_path, header):
    """Binance files have no header: the first row is a trade and must be counted; a
    header, if present, is ignored. Dates are printed in UTC with the local date tool."""
    csv = tmp_path / "t.csv"
    csv.write_text((HEADER if header else "") + ROWS)
    out = subprocess.run([str(ROOT / "ingest" / "inspect_csv.sh"), str(csv)], check=True,
                         capture_output=True, text=True, env={**os.environ, "LC_ALL": "C"}).stdout
    assert "Lignes de trades : 3" in out
    assert f"En-tête : {'oui' if header else 'non'}" in out
    assert "True: 2" in out and "False: 1" in out
    assert "Moyenne : 1.67   Maximum : 3" in out          # (3 + 1 + 1) / 3 trades
    assert "Premier trade (UTC) : 2026-11-01 00:00:00" in out
    assert "Dernier trade (UTC) : 2026-11-01 23:59:58" in out
