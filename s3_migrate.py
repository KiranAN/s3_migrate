
import argparse
import csv
import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import boto3
from botocore.config import Config


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger(__name__)


def read_folders(csv_file):
    """Read and validate folder names from CSV."""
    folders = []

    with open(csv_file, newline="", encoding="utf-8-sig") as file:
        reader = csv.DictReader(file)

        if not reader.fieldnames or "folder" not in reader.fieldnames:
            raise ValueError("CSV must contain a 'folder' column")

        for row in reader:
            folder = (row.get("folder") or "").strip().strip("/")

            if not folder:
                continue

            # Allow simple folder names such as 1a, 2a, customer_123
            if not re.fullmatch(r"[A-Za-z0-9_-]+", folder):
                raise ValueError(f"Invalid folder name: {folder}")

            folders.append(folder)

    return list(dict.fromkeys(folders))


def migrate_folder(
    s3,
    source_bucket,
    destination_bucket,
    folder,
    source_prefix="",
    destination_prefix="",
    dry_run=False,
    page_size=1000,
    max_workers=20
):
    source_folder = f"{source_prefix}{folder}/"
    destination_folder = f"{destination_prefix}{folder}/"

    logger.info("Starting folder migration: %s", folder)

    paginator = s3.get_paginator("list_objects_v2")

    copied = 0
    pages_processed = 0

    def copy_object(obj):
        source_key = obj["Key"]

        relative_key = source_key[len(source_folder):]

        if not relative_key:
            return False

        destination_key = destination_folder + relative_key

        if dry_run:
            return True

        s3.copy_object(
            Bucket=destination_bucket,
            Key=destination_key,
            CopySource={
                "Bucket": source_bucket,
                "Key": source_key
            }
        )

        return True

    with ThreadPoolExecutor(max_workers=max_workers) as executor:

        for page in paginator.paginate(
            Bucket=source_bucket,
            Prefix=source_folder,
            PaginationConfig={
                "PageSize": page_size
            }
        ):
            pages_processed += 1

            objects = page.get("Contents", [])

            # Copy objects concurrently, but only one listing page
            # is submitted at a time to keep memory bounded.
            results = executor.map(copy_object, objects)

            page_copied = sum(
                1 for result in results if result
            )

            copied += page_copied

            logger.info(
                "Folder=%s Page=%s Objects=%s Total=%s",
                folder,
                pages_processed,
                len(objects),
                copied
            )

    logger.info(
        "Folder=%s listing complete. Pages=%s Objects=%s",
        folder,
        pages_processed,
        copied
    )

    # Keep migration metadata separate from original 1.json
    metadata_key = f"{destination_folder}_migration.json"

    metadata = {
        "folder": folder,
        "source_bucket": source_bucket,
        "destination_bucket": destination_bucket,
        "source_prefix": source_folder,
        "destination_prefix": destination_folder,
        "migration_status": (
            "dry_run" if dry_run else "completed"
        ),
        "objects_copied": copied,
        "pages_processed": pages_processed,
        "migrated_at": datetime.now(timezone.utc).isoformat()
    }

    if dry_run:
        logger.info(
            "[DRY RUN] Would create metadata: s3://%s/%s",
            destination_bucket,
            metadata_key
        )
        return

    s3.put_object(
        Bucket=destination_bucket,
        Key=metadata_key,
        Body=json.dumps(metadata, indent=2).encode("utf-8"),
        ContentType="application/json"
    )

    logger.info(
        "Metadata created: s3://%s/%s",
        destination_bucket,
        metadata_key
    )


def main():
    parser = argparse.ArgumentParser(
        description="Paginated S3 to S3 folder migration"
    )

    parser.add_argument("--source-bucket", required=True)
    parser.add_argument("--destination-bucket", required=True)
    parser.add_argument("--csv", required=True)
    parser.add_argument("--profile", default=None)

    parser.add_argument("--source-prefix", default="")
    parser.add_argument("--destination-prefix", default="")

    parser.add_argument("--page-size", type=int, default=1000)
    parser.add_argument("--max-workers", type=int, default=20)

    parser.add_argument(
        "--dry-run",
        action="store_true"
    )

    args = parser.parse_args()

    if not 1 <= args.page_size <= 1000:
        parser.error("--page-size must be between 1 and 1000")

    if args.max_workers < 1:
        parser.error("--max-workers must be at least 1")

    # Retry transient S3 errors
    config = Config(
        retries={
            "max_attempts": 10,
            "mode": "adaptive"
        },
        max_pool_connections=args.max_workers + 10
    )

    session = boto3.Session(
        profile_name=args.profile
    )

    s3 = session.client(
        "s3",
        config=config
    )

    folders = read_folders(args.csv)

    if not folders:
        logger.warning("No folders found in CSV")
        return

    logger.info("Source bucket: %s", args.source_bucket)
    logger.info("Destination bucket: %s", args.destination_bucket)
    logger.info("Selected folders: %s", folders)
    logger.info("Page size: %s", args.page_size)
    logger.info("Max workers: %s", args.max_workers)
    logger.info("Dry run: %s", args.dry_run)

    for folder in folders:
        migrate_folder(
            s3=s3,
            source_bucket=args.source_bucket,
            destination_bucket=args.destination_bucket,
            folder=folder,
            source_prefix=args.source_prefix,
            destination_prefix=args.destination_prefix,
            dry_run=args.dry_run,
            page_size=args.page_size,
            max_workers=args.max_workers
        )

    logger.info("Migration completed")


if __name__ == "__main__":
    main()
