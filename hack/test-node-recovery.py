#!/usr/bin/env python3
"""Exercise daemon loss on a dedicated two-worker Kind cluster with Kontinue installed."""

import argparse

from node_recovery import cluster
from node_recovery.checkpoint import (
    capture_scratch,
    fingerprint,
    incomplete_capture,
    reused_page_repair,
)
from node_recovery.paging import pager_cancel, pager_offline, pager_placement, paging
from node_recovery.restore import cross_node
from node_recovery.templates import pin_pressure, template_start_failure, views
from node_recovery.worker import cordon, live, missing


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cluster", required=True, help="dedicated recovery test Kind cluster")
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--base-image", required=True, help="preloaded image with Python and ktd")
    parser.add_argument(
        "--case",
        choices=[
            "all",
            "live",
            "views",
            "pin-pressure",
            "template-start-failure",
            "missing",
            "arenafs",
            "large",
            "core",
            "l2-page-cache",
            "cordon",
            "paging",
            "pager-loss",
            "pager-offline",
            "pager-placement",
            "pager-cancel",
            "fingerprint",
            "incomplete-capture",
            "capture-scratch",
            "reused-page-repair",
        ],
        default="all",
    )
    args = parser.parse_args()
    cluster.configure(args)
    cases = {
        "live": live,
        "views": views,
        "pin-pressure": pin_pressure,
        "template-start-failure": template_start_failure,
        "missing": missing,
        "arenafs": lambda: cross_node(8, True),
        "large": lambda: cross_node(1024, False),
        "core": lambda: cross_node(8, False, damage_core=True),
        "l2-page-cache": lambda: cross_node(96, False, check_page_cache=True),
        "cordon": cordon,
        "paging": paging,
        "pager-loss": lambda: paging(True),
        "pager-offline": pager_offline,
        "pager-placement": pager_placement,
        "pager-cancel": pager_cancel,
        "fingerprint": fingerprint,
        "incomplete-capture": incomplete_capture,
        "capture-scratch": capture_scratch,
        "reused-page-repair": reused_page_repair,
    }
    for name, test_case in cases.items():
        if args.case in ("all", name):
            print(f"Testing {name}", flush=True)
            test_case()


if __name__ == "__main__":
    main()
