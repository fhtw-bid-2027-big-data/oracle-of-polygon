"""Package the committed repository as a ZIP next to the repository directory."""

import subprocess
from pathlib import Path


if __name__ == "__main__":
    repo = Path(__file__).resolve().parent
    archive = repo.parent / "oracle-of-polygon.zip"
    subprocess.run(
        [
            "git",
            "archive",
            "--format=zip",
            "--prefix=oracle-of-polygon/",
            f"--output={archive}",
            "HEAD",
        ],
        cwd=repo,
        check=True,
    )
    print(f"Created {archive}")
