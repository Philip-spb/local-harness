"""Record explicit operator resolution after an interrupted benchmark operation."""

import argparse
import time

from benchmark_support.lifecycle import (
    START,
    journal_operations,
    manifest,
    operation_records,
    require,
)
from benchmark_support.output import benchmark_lock
from benchmark_support.sandbox import check_daemon, inspect_identity, inventory_id


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("start_file", help="basename of the operation's start record")
    parser.add_argument(
        "--creation-settled",
        action="store_true",
        required=True,
        help="all daemon create requests have finished or been ruled out",
    )
    parser.add_argument(
        "--clients-and-readers-cleaned",
        action="store_true",
        required=True,
        help="all local clients were reaped and reader threads and pipes closed",
    )
    parser.add_argument(
        "--note", required=True, help="how the operator verified cleanup"
    )
    args = parser.parse_args()
    require(START.fullmatch(args.start_file), "invalid start record name")
    require(
        0 < len(args.note.strip()) <= 512, "provide a cleanup note of 1–512 characters"
    )
    prefix = args.start_file.removesuffix(".start.json")
    with benchmark_lock(resolving=True) as journal:
        operations = journal_operations(journal)
        names = operations.get(prefix, set())
        _, workers, _, completion = operation_records(journal, prefix, names)
        for other_prefix, other_names in operations.items():
            if other_prefix != prefix:
                operation_records(journal, other_prefix, other_names)
        _, fingerprint = manifest(journal, prefix, names)
        deadline = time.monotonic() + 40
        check_daemon(deadline, None)
        for worker, (expected, recorded_id) in workers.items():
            if completion == "removed":
                require(
                    inventory_id(deadline, worker, None, expected_id=recorded_id)
                    is None,
                    f"verifier removal was not confirmed for {worker}",
                )
                continue
            current_id = inventory_id(deadline, worker, None)
            if current_id is None:
                continue
            require(recorded_id == current_id, f"unconfirmed identity for {worker}")
            report = inspect_identity(deadline, worker, current_id, cancel=None)
            require(
                report["state"] == "stopped"
                and report["sessions"] == 0
                and report["image_digest"] == expected,
                f"cleanup not confirmed for {worker}",
            )
        resolution = {
            "manifest_sha256": fingerprint,
            "creation_settled": args.creation_settled,
            "client_and_reader_cleanup_confirmed": args.clients_and_readers_cleaned,
            "operator_note": args.note.strip(),
        }
        if completion == "removed":
            resolution["inventory_absence_confirmed"] = True
        journal.publish_json(prefix + ".resolution.json", resolution)


if __name__ == "__main__":
    main()
