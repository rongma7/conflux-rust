#!/usr/bin/env python3
"""A node whose truncation and import are refused, as they are while it
prepares a snapshot for a peer, asks again and still catches up.

The store refuses to truncate the history or to begin an import while a
snapshot is being prepared, and the sync asks for the snapshot again later
instead of waiting. Preparing takes milliseconds at the size of a test, so the
followers are configured to refuse their first truncations and imports the way
the store does (`dev_lvmt_refused_truncations`, `dev_lvmt_refused_imports`).

The scenario is the one of restart_across_era_fork_import_test: the followers
truncate their history to the common ancestor, then import on top of it. Each
step is refused first, and done when asked again.
"""
import os
import sys

USE_LVMT = os.environ.get("USE_LVMT_STORAGE", "").lower() in ("1", "true", "yes")

if not USE_LVMT and "--print-test-params" not in sys.argv:
    # The truncation and the refusals exist only with LVMT.
    print("Skipping restart_across_era_import_refused_test under MPT", flush=True)
    sys.exit(0)

sys.path.insert(1, os.path.dirname(sys.path[0]))

from restart_across_era_fork_import_test import (
    FOLLOWERS,
    RestartAcrossEraForkImportTest,
)

REFUSED = 2

TRUNCATION_REFUSED = "refusing the truncation as configured for tests"
TRUNCATION_LATER = "a snapshot is being prepared, truncating to height"
IMPORT_REFUSED = "refusing the import as configured for tests"
IMPORT_LATER = "a snapshot is being prepared for a peer, importing"
TRUNCATING = "LVMT: truncating the history to height"


class RestartAcrossEraImportRefusedTest(RestartAcrossEraForkImportTest):
    def set_test_params(self):
        super().set_test_params()
        self.conf_parameters["dev_lvmt_refused_truncations"] = str(REFUSED)
        self.conf_parameters["dev_lvmt_refused_imports"] = str(REFUSED)

    def run_test(self):
        # Catches up on the second miner's chain, see the base test.
        super().run_test()
        for i in FOLLOWERS:
            log_text = self._read_log(i, 0)
            counts = {m: log_text.count(m) for m in (
                TRUNCATION_REFUSED, TRUNCATION_LATER, IMPORT_REFUSED,
                IMPORT_LATER, TRUNCATING)}
            self.log.info("node %d: %s", i, counts)
            for refused, later in ((TRUNCATION_REFUSED, TRUNCATION_LATER),
                                   (IMPORT_REFUSED, IMPORT_LATER)):
                assert counts[refused] == REFUSED, \
                    "node {}: {!r} {} times, not {}".format(
                        i, refused, counts[refused], REFUSED)
                assert counts[later] == REFUSED, \
                    "node {}: {!r} {} times, not {}".format(
                        i, later, counts[later], REFUSED)
            # Each refused truncation was asked for again, and the last one
            # was done.
            assert counts[TRUNCATING] > REFUSED, \
                "node {}: truncated {} times".format(i, counts[TRUNCATING])


if __name__ == "__main__":
    RestartAcrossEraImportRefusedTest().main()
