"""OrientDB LSQB benchmark module: embedded runner in the orientdb image, SQL only (see shared/orient_family.py)."""

import os

from ._common import data_dir_merged
import orient_family


def run_benchmark():
    return orient_family.run_lsqb("orientdb", os.path.basename(data_dir_merged()))
