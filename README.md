# Snakemake storage plugin: SRA

A Snakemake storage plugin for retrieving NCBI SRA accessions with
`fasterq-dump`.

## Requirements

- Python 3.11+
- Snakemake
- `sra-tools` installed and `fasterq-dump` available on `PATH`

## Installation

Install from a local checkout:

```bash
pip install /path/to/snakemake-storage-plugin-sra
```

Or install from GitHub:

```bash
pip install git+https://github.com/ccondon894/snakemake-storage-plugin-sra.git
```

Once its installed in the same environment as Snakemake, the plugin should be discovered
automatically as storage provider `sra`.

## Supported Queries

- `sra://SRR390728`
- `sra://ERR000001`
- `sra://SRP000001/{sample}`
- `sra://PRJNA750331/{sample}`

Project and BioProject queries are intended for wildcard expansion. Concrete run
accessions are retrieved with `fasterq-dump`.

## Usage

An example Snakemake input:

```python
rule example:
    input:
        "sra://SRR390728"
    output:
        "done.txt"
    shell:
        "find {input} -type f > {output}"
```

Retrieval converts an accession automatically into a local directory containing one or
more FASTQ files.
