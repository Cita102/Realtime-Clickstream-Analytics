"""Small helpers of the host-side tools."""
import os

import pytest

from clickstream import reset_experiment, settings
from clickstream.kafka.replay import mask_ip
from clickstream.reference.extract_products import to_cell


def test_dotenv_does_not_override_existing_variables(monkeypatch, tmp_path):
    env = tmp_path / ".env"
    env.write_text("# comment\nDOTENV_A='from file'\nDOTENV_B=x=y\n\n", encoding="utf-8")
    monkeypatch.setenv("DOTENV_A", "already set")
    monkeypatch.setenv("DOTENV_B", "")   # registers the variable for clean-up
    monkeypatch.delenv("DOTENV_B")
    settings.load_dotenv(env)
    assert os.environ["DOTENV_A"] == "already set"
    assert os.environ["DOTENV_B"] == "x=y"


@pytest.mark.parametrize("name", ["", ".", "..", "a/b", "../x", "a b", "-rf", "a;ls"])
def test_unsafe_checkpoint_names_are_refused(name):
    assert reset_experiment.NAME.match(name) is None


def test_checkpoint_path_stays_under_the_root(monkeypatch):
    fs = reset_experiment.Hdfs()
    monkeypatch.setattr(fs, "exists", lambda path: False)
    assert fs.resolve("demo_1") == "/user/spark/checkpoints/demo_1"
    with pytest.raises(SystemExit):
        fs.resolve("../other")


def test_ip_addresses_are_masked_before_printing():
    assert mask_ip("192.0.2.17") == "192.0.x.x"
    assert mask_ip("2001:db8::1") == "<masked>"


def test_csv_cells_keep_the_source_value():
    assert [to_cell(v) for v in (None, True, False, 1.5, "a", ["x", 1])] == ["", "true", "false", "1.5", "a", '["x",1]']
