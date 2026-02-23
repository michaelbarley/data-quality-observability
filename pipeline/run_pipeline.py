"""Run both pipeline stages in sequence."""

import ingest
import transform

if __name__ == "__main__":
    ingest.main()
    transform.main()
