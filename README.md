# snakemake-software-deployment-plugin-conda

A Snakemake software deployment plugin for conda packages, using [py-rattler](https://conda.github.io/rattler/py-rattler) for ultra fast and robust environment deployment.

For pinned environments, package metadata is read from the archives cached by
Snakemake, avoiding a separate Rattler download and shared-cache extraction.