"""Tests for CLI 'flowfile convert yxdb'.

Run with:
    pytest flowfile/tests/test_cli_convert.py -v

Runs on the synthetic `.yxdb` files in `flowfile_core/tests/support_files/data/yxdb`.
"""

from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest

from flowfile.__main__ import main

YXDB_DIR = Path(__file__).resolve().parents[2] / "flowfile_core" / "tests" / "support_files" / "data" / "yxdb"
SAMPLE = YXDB_DIR / "synthetic_classic.yxdb"
AMP_SAMPLE = YXDB_DIR / "synthetic_amp.yxdb"


def run_cli(*argv: str) -> int:
    with patch('sys.argv', ['flowfile', *argv]), pytest.raises(SystemExit) as exit_info:
        main()
    return exit_info.value.code


@pytest.mark.parametrize('sample', [SAMPLE, AMP_SAMPLE], ids=['classic', 'amp'])
def test_convert_one_file_into_an_out_dir(tmp_path: Path, capsys, sample: Path):
    assert run_cli('convert', 'yxdb', str(sample), '--out', str(tmp_path)) == 0

    written = tmp_path / f'{sample.stem}.parquet'
    assert pl.read_parquet(written)['name'].to_list() == ['Amélie', 'Bram', None, 'Chiara Østergaard-Vandenberg']

    captured = capsys.readouterr()
    assert '4 rows x 13 cols' in captured.out
    assert '1 converted, 0 skipped, 0 failed' in captured.out


def test_convert_a_directory_recursively(tmp_path: Path, capsys):
    nested = tmp_path / 'src' / 'nested'
    nested.mkdir(parents=True)
    (nested / 'copy.yxdb').write_bytes(AMP_SAMPLE.read_bytes())

    assert run_cli('convert', 'yxdb', str(tmp_path / 'src'), '--out', str(tmp_path / 'out')) == 0
    assert (tmp_path / 'out' / 'nested' / 'copy.parquet').exists()

    assert run_cli('convert', 'yxdb', str(tmp_path / 'src'), '--out', str(tmp_path / 'out')) == 0
    assert '0 converted, 1 skipped, 0 failed' in capsys.readouterr().out


def test_csv_flag_writes_csv(tmp_path: Path):
    assert run_cli('convert', 'yxdb', str(SAMPLE), '--out', str(tmp_path), '--csv') == 0
    assert (tmp_path / 'synthetic_classic.csv').exists()


def test_an_unreadable_file_fails_the_command_but_not_the_walk(tmp_path: Path, capsys):
    (tmp_path / 'broken.yxdb').write_bytes(b'nonsense' + b'\0' * 600)
    (tmp_path / 'good.yxdb').write_bytes(SAMPLE.read_bytes())

    assert run_cli('convert', 'yxdb', str(tmp_path), '--out', str(tmp_path / 'out')) == 1

    captured = capsys.readouterr()
    assert 'FAILED' in captured.err
    assert '1 converted, 0 skipped, 1 failed' in captured.out
    assert (tmp_path / 'out' / 'good.parquet').exists()


def test_missing_path_reports_usage(capsys):
    assert run_cli('convert', 'yxdb') == 1
    assert 'Usage: flowfile convert yxdb' in capsys.readouterr().err


def test_convert_appears_in_help(capsys):
    with patch('sys.argv', ['flowfile']):
        main()
    assert 'flowfile convert yxdb' in capsys.readouterr().out
