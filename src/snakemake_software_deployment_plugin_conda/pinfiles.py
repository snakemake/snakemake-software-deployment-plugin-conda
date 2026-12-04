from collections.abc import Generator
from pathlib import Path

from rattler.match_spec import MatchSpec


def get_urls_from_conda_pinfile(path: Path) -> Generator[str, None, None]:
    """Open a conda pinfile and yield its explicit package URLs."""
    with open(path, "r") as f:
        header = True
        for record in f:
            if header:
                if record.strip() == "@EXPLICIT":
                    header = False
            else:
                url = record.strip()
                MatchSpec.from_url(url)
                yield url
