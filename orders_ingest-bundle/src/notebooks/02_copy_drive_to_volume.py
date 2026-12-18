# Databricks notebook source
import os
import hashlib

# ------------------------------------------------------------
# 1. CONFIG (values come from the job parameters)
# ------------------------------------------------------------

dbutils.widgets.text("drive_connection", "google_drive")
dbutils.widgets.text("volume_base", "/Volumes/sdp_demo/raw/landing/source_files")
dbutils.widgets.text("erp_folder_url", "")
dbutils.widgets.text("crm_folder_url", "")
dbutils.widgets.text("pos_folder_url", "")

CONNECTION = dbutils.widgets.get("drive_connection")
VOLUME_BASE = dbutils.widgets.get("volume_base")

DRIVE_FOLDERS = {
    "erp": dbutils.widgets.get("erp_folder_url"),
    "crm": dbutils.widgets.get("crm_folder_url"),
    "pos": dbutils.widgets.get("pos_folder_url"),
}


# ------------------------------------------------------------
# 2. READ ALL CSV FILES OF ONE DRIVE FOLDER (as raw bytes)
# ------------------------------------------------------------

def read_drive_folder(drive_url):
    return (
        spark.read.format("binaryFile")
        .option("databricks.connection", CONNECTION)
        .option("pathGlobFilter", "*.csv")
        .load(drive_url)
        .select("path", "content")
        .collect()
    )


# ------------------------------------------------------------
# 3. COPY ONE FILE INTO THE VOLUME (named by its content hash)
# same content = same hash = skipped, so no duplicate files
# ------------------------------------------------------------

def copy_file(source, drive_file):
    content_hash = hashlib.md5(drive_file.content).hexdigest()
    target = f"{VOLUME_BASE}/{source}/{content_hash}.csv"

    if os.path.exists(target):
        print(f"SKIPPED (same content already copied): {source} | {drive_file.path}")
        return False

    with open(target, "wb") as out:
        out.write(drive_file.content)
    print(f"COPIED: {source} | {drive_file.path} -> {content_hash}.csv")
    return True


# ------------------------------------------------------------
# 4. RUN FOR ALL THREE SOURCES
# ------------------------------------------------------------

for source, drive_url in DRIVE_FOLDERS.items():
    os.makedirs(f"{VOLUME_BASE}/{source}", exist_ok=True)

    drive_files = read_drive_folder(drive_url)
    copied = sum(copy_file(source, f) for f in drive_files)

    print(f"== {source}: {len(drive_files)} files found, {copied} copied, {len(drive_files) - copied} skipped ==")