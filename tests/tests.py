import logging
import re
from typing import Optional, Type

import pytest

from snakemake_interface_storage_plugins.tests import TestStorageBase
from snakemake_interface_storage_plugins.storage_provider import StorageProviderBase
from snakemake_interface_storage_plugins.settings import StorageProviderSettingsBase
from snakemake_storage_plugin_sra import StorageProvider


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
