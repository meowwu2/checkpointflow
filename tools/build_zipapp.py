"""Build a dependency-free executable archive entirely offline."""

from pathlib import Path
import shutil
import tempfile
import zipapp


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    output = root / "dist" / "checkpointflow.pyz"
    output.parent.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as staging:
        target = Path(staging)
        shutil.copytree(
            root / "checkpointflow", target / "checkpointflow",
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        )
        zipapp.create_archive(
            target, output, main="checkpointflow.cli:main", compressed=True,
        )
    print(output)


if __name__ == "__main__":
    main()
