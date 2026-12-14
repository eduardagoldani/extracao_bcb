"""Allow running raw extraction via `python -m br_dsge_mix.data`."""

from br_dsge_mix.data.ingestion import main

if __name__ == "__main__":
    raise SystemExit(main())
