#!/usr/bin/env python3
"""restart_across_era_import_test with PoS on and a short pending window, so
that the restarted nodes hold historical commits and import on top of their
historical tip: the peer sends only what changed above it.
"""
import os
import sys

sys.path.insert(1, os.path.dirname(sys.path[0]))

from restart_across_era_import_test import RestartAcrossEraImportTest


class RestartAcrossEraIncrementalImportTest(RestartAcrossEraImportTest):
    expected_base = "Some"

    def set_test_params(self):
        super().set_test_params()
        del self.conf_parameters["pos_reference_enable_height"]
        self.conf_parameters["lvmt_pending_retention_commits"] = "20"


if __name__ == "__main__":
    RestartAcrossEraIncrementalImportTest().main()
