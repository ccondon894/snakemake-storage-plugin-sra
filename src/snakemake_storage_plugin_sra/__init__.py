from dataclasses import dataclass, field
from typing import Any, Iterable, Optional, List
from snakemake_interface_storage_plugins.storage_provider import (  # noqa
    QueryType,
    StorageProviderBase,
    StorageQueryValidationResult,
    ExampleQuery,
    Operation,
)
from snakemake_interface_storage_plugins.storage_object import (
    StorageObjectRead,
    StorageObjectGlob,
    retry_decorator,
)
from snakemake_interface_storage_plugins.io import IOCacheStorageInterface, Mtime
# Raise errors that will not be handled within this plugin but thrown upwards to
# Snakemake and the user as WorkflowError.
from snakemake_interface_common.exceptions import WorkflowError  # noqa
import re
import subprocess
import urllib.request
import urllib.error
import xml.etree.ElementTree as ET
from datetime import datetime


_SRA_PATTERN = re.compile(r"^[SED]RR\d{6,}$")

# Required:
# Implementation of your storage provider
# This class can be empty as the one below.
# You can however use it to store global information or maintain e.g. a connection
# pool.
# Inside of the provider, you can use self.logger (a normal Python logger of type
# logging.Logger) to log any additional informations or
# warnings.
class StorageProvider(StorageProviderBase):
    # For compatibility with future changes, you should not overwrite the __init__
    # method. Instead, use __post_init__ to set additional attributes and initialize
    # futher stuff.

    def __post_init__(self):
        # This is optional and can be removed if not needed.
        # Alternatively, you can e.g. prepare a connection to your storage backend here.
        # and set additional attributes.
        pass
        
    @classmethod
    def example_queries(cls) -> List[ExampleQuery]:
        """Return an example queries with description for this storage provider (at
        least one)."""
        return [ExampleQuery("sra://SRR390728", "Example run", QueryType.INPUT)]

    def rate_limiter_key(self, query: str, operation: Operation) -> Any:
        """Return a key for identifying a rate limiter given a query and an operation.

        This is used to identify a rate limiter for the query.
        E.g. for a storage provider like http that would be the host name.
        For s3 it might be just the endpoint URL.
        """
        return "ncbi-sra"

    def default_max_requests_per_second(self) -> float:
        """Return the default maximum number of requests per second for this storage
        provider."""
        return 3.0

    def use_rate_limiter(self) -> bool:
        """Return False if no rate limiting is needed for this provider."""
        return True

    @classmethod
    def is_valid_query(cls, query: str) -> StorageQueryValidationResult:
        """Return whether the given query is valid for this storage provider."""
        # Ensure that also queries containing wildcards (e.g. {sample}) are accepted
        # and considered valid. The wildcards will be resolved before the storage
        # object is actually used.
        # Considering the following scenarios:
        # 1. sra://SRR12345678 → valid (bare accession)
        # 2. sra://SRP000001/{sample} → valid (BioProject with wildcard)
        # 3. sra://{accession} → valid (fully wildcarded)
        # 4. sra://FOO → invalid (doesn't match SRA ID pattern)
        # 5. sra:// → invalid (empty) 
        accession = query.removeprefix("sra://") 
        prefix = accession.split("{")[0].rstrip("/")
        if not prefix:
            return StorageQueryValidationResult(query, True)
        return StorageQueryValidationResult(query, bool(_SRA_PATTERN.match(prefix)))

    # If required, overwrite the method postprocess_query from StorageProviderBase
    # in order to e.g. normalize the query or add information from the settings to it.
    # Otherwise, remove this method as it will be inherited from the base class.
    def postprocess_query(self, query: str) -> str:
        return query

    # This can be used to change how the rendered query is displayed in the logs to
    # prevent accidentally printing sensitive information e.g. tokens in a URL.
    def safe_print(self, query: str) -> str:
        """Process the query to remove potentially sensitive information when printing."""
        return query


# Required:
# Implementation of storage object. If certain methods cannot be supported by your
# storage (e.g. because it is read-only see
# snakemake-storage-http for comparison), remove the corresponding base classes
# from the list of inherited items.
# Inside of the object, you can use self.provider to access the provider (e.g. for )
# self.provider.logger, see above, or self.provider.settings).
class StorageObject(StorageObjectRead, StorageObjectGlob):
    # For compatibility with future changes, you should not overwrite the __init__
    # method. Instead, use __post_init__ to set additional attributes and initialize
    # futher stuff.

    def __post_init__(self):
        # This is optional and can be removed if not needed.
        # Alternatively, you can e.g. prepare a connection to your storage backend here.
        # and set additional attributes.
        self.accession = self.query.removeprefix("sra://")


    @retry_decorator
    async def inventory(self, cache: IOCacheStorageInterface):
        """From this file, try to find as much existence and modification date
        information as possible. Only retrieve that information that comes for free
        given the current object.
        """
        # This is optional and can be left as is

        # If this is implemented in a storage object, results have to be stored in
        # the given IOCache object, using self.cache_key() as key.
        # Optionally, this can take a custom local suffix, needed e.g. when you want
        # to cache more items than the current query: self.cache_key(local_suffix=...)
        name = self.cache_key()
        if name in cache.exists_in_storage:
            return

        url = f"https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi?db=sra&id={self.accession}"
        with urllib.request.urlopen(url) as response:
            tree = ET.parse(response)
            run = tree.find(".//DocumentSummary/Item[@Name='Run']")
            if run is None:
                cache.exists_in_storage[name] = False
                return
                
            mtime_str = run.find("Item[@Name='last_modified']").text
            total_size = int(run.find("Item[@Name='total_size']").text)
            cache.exists_in_storage[name] = True  # ESummary returns data → exists
            cache.mtime[name] = Mtime(storage=datetime.strptime(mtime_str, "%Y-%m-%d").timestamp())
            cache.size[name] = total_size
            

    def get_inventory_parent(self) -> Optional[str]:
        """Return the parent directory of this object."""
        # this is optional and can be left as is
        return None

    def local_suffix(self) -> str:
        """Return a unique suffix for the local path, determined from self.query."""
        return self.accession

    def cleanup(self):
        """Perform local cleanup of any remainders of the storage object."""
        # self.local_path() should not be removed, as this is taken care of by
        # Snakemake.
        pass

    # Fallible methods should implement some retry logic.
    # The easiest way to do this (but not the only one) is to use the retry_decorator
    # provided by snakemake-interface-storage-plugins.
    @retry_decorator
    def exists(self) -> bool:
        # return True if the object exists
        url =  f"https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi?db=sra&term={self.accession}&retmax=0"
        try:
            with urllib.request.urlopen(url) as response:
                tree = ET.parse(response)
                count = int(tree.findtext(".//Count"))
                return count > 0
        except (urllib.error.URLError, ET.ParseError) as e:
            raise WorkflowError(f"Failed to check existence of {self.accession}: {e}")

    @retry_decorator
    def mtime(self) -> float:
        # return the modification time
        url = f"https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi?db=sra&id={self.accession}"
        try:
            with urllib.request.urlopen(url) as response:
                tree = ET.parse(response)
                root = tree.getroot()
                # Navigate from DocumentSummarySet > DocumentSummary > Run
                run = root.find(".//DocumentSummary/Item[@Name='Run']")
                if run is None:
                    return 0
                mtime_str = run.find("Item[@Name='last_modified']").text
                dt = datetime.strptime(mtime_str, "%Y-%m-%d")
                return dt.timestamp()
        
        except (urllib.error.URLError, ET.ParseError) as e:
            raise WorkflowError(f"Failed to retrieve mtime of {self.accession}: {e}")
                

    @retry_decorator
    def size(self) -> int:
        # return the size in bytes
        url = f"https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi?db=sra&id={self.accession}"
        try:
            with urllib.request.urlopen(url) as response:
                tree = ET.parse(response)
                root = tree.getroot()
                # Navigate from DocumentSummarySet > DocumentSummary > Run
                run = root.find(".//DocumentSummary/Item[@Name='Run']")
                if run is None:
                    return 0
                size = int(run.find("Item[@Name='total_size']").text)
                return size
                
        except (urllib.error.URLError, ET.ParseError) as e:
            raise WorkflowError(f"Failed to retrieve size of {self.accession}: {e}")

    @retry_decorator
    def local_footprint(self) -> int:
        # Local footprint is the size of the object on the local disk.
        # For directories, this should return the recursive sum of the
        # directory file sizes.
        # If the storage provider supports ondemand eligibility (see retrieve_object()
        # below), this should return 0 if the object is not downloaded but e.g.
        # mounted upon retrieval.
        # If this method is not overwritten here, it defaults to self.size().
        ...

    @retry_decorator
    def retrieve_object(self):
        # Ensure that the object is accessible locally under self.local_path()
        # Optionally, this can make use of the attribute self.is_ondemand_eligible,
        # which indicates that the object could be retrieved on demand,
        # e.g. by only symlinking or mounting it from whatever network storage this
        # plugin provides. For example, objects with self.is_ondemand_eligible == True
        # could mount the object via fuse instead of downloading it.
        # The job can then transparently access only the parts that matter to it
        # without having to wait for the full download.
        # On demand eligibility is calculated via Snakemake's access pattern annotation.
        # If no access pattern is annotated by the workflow developers,
        # self.is_ondemand_eligible is by default set to False.

        outdir = self.local_path()
        outdir.mkdir(parents=True, exist_ok=True)
        try:
            subprocess.run(
                ["fasterq-dump", "--outdir", str(outdir), self.accession],
                check=True,
                capture_output=True,
                text=True,
            )
                
        except subprocess.CalledProcessError as e:
            raise WorkflowError(
                f"fastq-dump failed for {self.accession}: {e.stderr or e.stdout}"
            )



    # The following to methods are only required if the class inherits from
    # StorageObjectGlob.

    @retry_decorator
    def list_candidate_matches(self) -> Iterable[str]:
        """Return a list of candidate matches in the storage for the query."""
        # This is used by glob_wildcards() to find matches for wildcards in the query.
        # The method has to return concretized queries without any remaining wildcards.
        # Use snakemake_executor_plugins.io.get_constant_prefix(self.query) to get the
        # prefix of the query before the first wildcard.
        return []
