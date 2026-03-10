# -----------------------------------------------------------------------------
# Centific AIDF Platform
# Module        : Vision AI Batch Annotation
# Description   : Processing interface for Vision AI Batch processors.
#                 Defines ONLY frame-processing responsibilities.
# -----------------------------------------------------------------------------

from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Dict, List

import numpy as np


class VisionBatchProcessorInterface(ABC):
    """
    Interface defining the processing contract for Vision AI Batch processors.

    NOTE:
    Scheduler lifecycle, configuration loading, and API execution
    are handled outside this interface (AppController + Service layer).

    This interface ONLY covers:
        - Exchange discovery
        - Frame processing
        - Annotation
        - Storage path construction
        - Batch window execution
    """

    # ═══════════════════════════════════════════════════════════════
    # Exchange Discovery
    # ═══════════════════════════════════════════════════════════════

    @abstractmethod
    def fetch_active_exchanges(self) -> List[Dict[str, Any]]:
        """
        Discover active Vision AI exchanges from RabbitMQ.

        Returns:
            [
                {
                    "name": "...",
                    "service": "...",
                    "device_id": "..."
                }
            ]
        """
        pass

    @abstractmethod
    def resolve_service(self, exchange_name: str) -> str:
        """
        Map exchange name → service folder.

        Example:
            uuid_uuid_1 → crowd_counting
        """
        pass

    # ═══════════════════════════════════════════════════════════════
    # Frame Processing
    # ═══════════════════════════════════════════════════════════════

    @abstractmethod
    def annotate_frame(
        self,
        image: np.ndarray,
        objects: List[Dict[str, Any]],
    ) -> np.ndarray:
        """
        Draw bounding boxes and labels on frame.
        """
        pass

    @abstractmethod
    def build_minio_path(
        self,
        service: str,
        device_id: str,
        frame_number: str,
        timestamp: datetime,
    ) -> str:
        """
        Construct MinIO object key.

        Format:
            <service>/<device_id>/YYYY-MM-DD/HH-MM/frame_<N>.jpg
        """
        pass

    # ═══════════════════════════════════════════════════════════════
    # Batch Execution
    # ═══════════════════════════════════════════════════════════════

    @abstractmethod
    def run_window(self) -> Dict[str, Any]:
        """
        Execute one scheduled batch window.

        Expected flow:
            1. Discover exchanges
            2. Start consumers
            3. Process frames
            4. Stop consumers
            5. Return metrics

        Returns:
            {
                "frames_annotated": int,
                "frames_uploaded": int,
                "elapsed_seconds": float,
                "exchanges_discovered": int
            }
        """
        pass

    # ═══════════════════════════════════════════════════════════════
    # Metrics
    # ═══════════════════════════════════════════════════════════════

    @abstractmethod
    def get_metrics(self) -> Dict[str, Any]:
        """
        Return processor metrics.

        Example:
            {
                "frames_annotated": int,
                "frames_uploaded": int
            }
        """
        pass