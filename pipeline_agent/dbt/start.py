"""Start dbt with the arguments a file holds (run by dbt's own Python, with ``-I``).

What dbt is asked to do has the size of the source: the query of all checks of a wide table is longer than an operating
system takes as an argument (Linux: 128 KB each). A file has no such limit."""
import json
import sys

if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as f:
        sys.argv = ["dbt", *json.load(f)]
    from dbt.cli.main import cli
    sys.exit(cli())
