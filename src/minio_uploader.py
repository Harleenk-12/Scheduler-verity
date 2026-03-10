# -----------------------------------------------------------------------------
# Centific AIDF Platform - Code Documentation
# -----------------------------------------------------------------------------
# Epic ID       :
# Story ID      :
# Module        : Crowd Counting
# Author        : Vishal Kumar
# Created Date  : 09-10-2025
# Last Modified :
# Version       : 1
# -----------------------------------------------------------------------------
# Description   : Module to handle file uploads to Minio storage client.
# -----------------------------------------------------------------------------
# Dependencies  :
# [Minio]

# -----------------------------------------------------------------------------
# Copyright (c) 2024 Centific. All rights reserved.
# Licensed under the Centific proprietary license. Unauthorized copying of this
# file, via any medium, is strictly prohibited.
# -----------------------------------------------------------------------------
# -----------------------------------------------------------------------------
# Change Log:
# -----------------------------------------------------------------------------
# Date          | Author       | Version    | Description
# -----------------------------------------------------------------------------
#
# -----------------------------------------------------------------------------

# -----------------------------------------------------------------------------
# Function Definitions and Implementation
# -----------------------------------------------------------------------------

from __future__ import annotations

import io
import mimetypes

import cv2
from minio import Minio


class MinioClient:
    """OOP wrapper around MinIO SDK for simplified uploads and bucket handling."""

    def __init__(self, endpoint, bucket, access_key, secret_key, logger, log_handler):
        self.bucket = bucket
        self.client = Minio(
            endpoint,
            access_key=access_key,
            secret_key=secret_key,
            secure=False,
        )
        self.logger = logger
        self.log_handler = log_handler
        self.logger.info(f"MinIO endpoint={endpoint} bucket={bucket}")

    def ensure_bucket(self):
        """Ensure bucket exists. Returns False if MinIO unreachable or creation fails."""
        try:
            if not self.client.bucket_exists(self.bucket):
                self.client.make_bucket(self.bucket)
                self.logger.info(f"Minio bucket created: {self.bucket}")
            return True
        except Exception as e:
            self.logger.warning(f" Minio bucket creation failed: {e}")
            return False

    def upload_frame(self, frame, minio_path, ext=".jpg"):
        try:
            if not self.client:
                self.logger.error("MinIO client unavailable")
                return False

            self.logger.debug("Uploading frame to MinIO")

            success, encoded_img = cv2.imencode(ext, frame)
            if not success:
                self.logger.error("MinIO failed to encode frame")
                return False

            data = encoded_img.tobytes()
            img_bytes = io.BytesIO(data)

            ctype = mimetypes.guess_type(minio_path)[0] or "application/octet-stream"

            self.client.put_object(
                self.bucket,
                minio_path,
                img_bytes,
                length=len(data),
                content_type=ctype,
            )

            self.logger.debug(f"Uploaded → {self.bucket}/{minio_path}")
            return True

        except Exception as e:
            self.logger.error(f"MinIO upload failed: {e}")
            return False
