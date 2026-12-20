"""YouTrackDB LSQB benchmark module: same runner and SQL as OrientDB, in the youtrackdb image (see shared/orient_family.py)."""

import os

from ._common import data_dir_merged
import orient_family


def run_benchmark():
    return orient_family.run_lsqb("youtrackdb", os.path.basename(data_dir_merged()))
