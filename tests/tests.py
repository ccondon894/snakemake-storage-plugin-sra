import logging
import re
import subprocess
from typing import Optional, Type

import pytest
from tenacity import RetryError
from unittest.mock import patch
from snakemake_interface_storage_plugins.tests import TestStorageBase
from snakemake_interface_storage_plugins.storage_provider import StorageProviderBase
from snakemake_interface_storage_plugins.settings import StorageProviderSettingsBase
from snakemake_storage_plugin_sra import StorageObject, StorageProvider


class TestStorage(TestStorageBase):
    __test__ = True
    # set to True if the storage is read-only
    retrieve_only = True
    # set to True if the storage is write-only
    store_only = False
    # set to False if the storage does not support deletion
    delete = False
    # set to True if the storage object implements support for touching (inherits from
    # StorageObjectTouch)
    touch = False
    # set to False if also directory upload/download should be tested (if your plugin
    # supports directory down-/upload, definitely do that)
    files_only = True

    def get_query(self, tmp_path) -> str:
        # Return a query. If retrieve_only is True, this should be a query that
        # is present in the storage, as it will not be created.
        return  "sra://SRR390728"

    def get_query_not_existing(self, tmp_path) -> str:
        # Return a query that is not present in the storage.
        return "sra://SRR00000000"

    def get_storage_provider_cls(self) -> Type[StorageProviderBase]:
        # Return the StorageProvider class of this plugin
        return StorageProvider

    def get_storage_provider_settings(self) -> Optional[StorageProviderSettingsBase]:
        # instantiate StorageProviderSettings of this plugin as appropriate
        ...


@pytest.mark.parametrize(
    "query,expected",
    [
        ("sra://SRR390728", True),
        ("sra://ERR000001", True),
        ("sra://SRP000001/{sample}", True),
        ("sra://PRJNA750331/{sample}", True),
        ("sra://PRJEB12345/{sample}", True),
        ("sra://{accession}", True),
        ("sra://FOO", False),
        ("sra://PRJXX12345", False),
        ("sra://SRR", False),
        ("sra://", False),
        ("SRR390728", False)
    ],
)
def test_query_validation(query, expected):
    assert bool(StorageProvider.is_valid_query(query)) == expected

def _make_provider(tmp_path):
    return StorageProvider(
        logger=logging.getLogger(__name__),
        local_prefix=tmp_path / "local_prefix",
        settings=None,
    )

def test_local_footprint_uses_remote_size_when_not_downloaded(tmp_path):
    provider = _make_provider(tmp_path)
    obj: StorageObject = provider.object("sra://SRR390728")
    with patch.object(obj, "size", return_value=12345):
        assert obj.local_footprint() == 12345


def test_local_footprint_sums_downloaded_directory(tmp_path):
    provider = _make_provider(tmp_path)
    obj: StorageObject = provider.object("sra://SRR390728")
    outdir = obj.local_path()
    outdir.mkdir(parents=True, exist_ok=True)
    (outdir / "SRR390728_1.fastq").write_text("AAAA")
    (outdir / "SRR390728_2.fastq").write_text("TTTT")

    assert obj.local_footprint() == 8


def test_retrieve_object_invokes_fasterq_dump(tmp_path):
    provider = _make_provider(tmp_path)
    obj: StorageObject = provider.object("sra://SRR390728")

    with patch("snakemake_storage_plugin_sra.subprocess.run") as mock_run:
        obj.retrieve_object()

    outdir = obj.local_path()
    assert outdir.exists()
    mock_run.assert_called_once_with(
        ["fasterq-dump", "--outdir", str(outdir), "SRR390728"],
        check=True,
        capture_output=True,
        text=True,
    )


def test_retrieve_object_raises_after_retries_on_fasterq_dump_error(tmp_path):
    provider = _make_provider(tmp_path)
    obj: StorageObject = provider.object("sra://SRR390728")

    with patch(
        "snakemake_storage_plugin_sra.subprocess.run",
        side_effect=subprocess.CalledProcessError(
            returncode=1,
            cmd=["fasterq-dump", "SRR390728"],
            stderr="boom",
        ),
    ) as mock_run:
        with pytest.raises(RetryError) as err:
            obj.retrieve_object()

    assert mock_run.call_count == 3
    assert "fastq-dump failed for SRR390728: boom" in str(
        err.value.last_attempt.exception()
    )

@pytest.mark.integration
def test_list_candidate_matches_study(tmp_path):
    provider = _make_provider(tmp_path)
    query = "sra://SRP000001/{sample}"
    obj = provider.object(query)
    matches = list(obj.list_candidate_matches())

    assert len(matches) > 0
    assert all(m.startswith("sra://SRP000001/") for m in matches)
    assert all(re.match(r"^sra://SRP000001/[SED]RR\d+$", m) for m in matches)


@pytest.mark.integration
def test_list_candidate_matches_bioproject(tmp_path):
    provider = _make_provider(tmp_path)
    query = "sra://PRJNA750331/{sample}"
    obj = provider.object(query)
    matches = list(obj.list_candidate_matches())

    assert len(matches) > 0
    assert all(m.startswith("sra://PRJNA750331/") for m in matches)
    assert all(re.match(r"^sra://PRJNA750331/[SED]RR\d+$", m) for m in matches)
