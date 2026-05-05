"""Project CLI / entry: delegates to the continuous pipeline (issue #14)."""

from pipeline.main import main


if __name__ == "__main__":
    raise SystemExit(main())
