"""Pulls files from each merchant's source on a schedule.

This ships with a local-filesystem implementation (glob over data/staging/)
since batch pull timing means Prefect's schedule -- not this module -- is
what makes it "periodic." Swap `fetch_local` for `fetch_sftp` / `fetch_s3`
when you're ready to point at real merchant systems; the interface
(return a list of local file paths ready to validate) stays the same.
"""
import glob
import os
import shutil
from dataclasses import dataclass


@dataclass
class FetchedFile:
    merchant_id: str
    path: str


def fetch_local(merchant_id: str, glob_pattern: str) -> list[FetchedFile]:
    paths = sorted(glob.glob(glob_pattern))
    return [FetchedFile(merchant_id=merchant_id, path=p) for p in paths]


def fetch_sftp(merchant_id: str, host: str, remote_path: str, local_dir: str) -> list[FetchedFile]:
    """Stub for real SFTP pulling. Swap in `paramiko` here when you have
    real credentials. Left unimplemented on purpose -- don't want to hand
    you fake connection code that looks like it works but doesn't."""
    raise NotImplementedError(
        "Wire up paramiko/fabric here with real merchant SFTP credentials."
    )


def move_to_processed(path: str, processed_dir: str) -> str:
    os.makedirs(processed_dir, exist_ok=True)
    dest = os.path.join(processed_dir, os.path.basename(path))
    shutil.move(path, dest)
    return dest


def move_to_quarantine(path: str, quarantine_dir: str) -> str:
    os.makedirs(quarantine_dir, exist_ok=True)
    dest = os.path.join(quarantine_dir, os.path.basename(path))
    shutil.move(path, dest)
    return dest
