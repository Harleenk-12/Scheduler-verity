# # -----------------------------------------------------------------------------
# # test.py
# # -----------------------------------------------------------------------------
# # Quick end-to-end test:
# #   1. Publishes a fake Vision AI message to RabbitMQ
# #   2. Triggers vision_ai_handler() directly to verify annotate + MinIO upload
# #   3. Lists MinIO bucket to confirm the file was saved
# #
# # Run:  python test.py
# # -----------------------------------------------------------------------------

# import base64
# import json
# import logging
# import sys

# import cv2
# import numpy as np
# import pika
# from minio import Minio

# # ── logging ──────────────────────────────────────────────────────────────────
# logging.basicConfig(
#     level=logging.INFO,
#     format="%(asctime)s  [%(levelname)-8s]  %(message)s",
# )
# logger = logging.getLogger("PipelineTest")

# # ── config (change these if your .env differs) ───────────────────────────────
# RABBITMQ_HOST     = "10.0.0.9"
# RABBITMQ_PORT     = 5672
# RABBITMQ_USER     = "admin"
# RABBITMQ_PASS     = "1lukNSMiGvYaf527SpYiFjCf66NV0d5J"
# EXCHANGE_NAME     = "vision_ai_exchange"

# MINIO_ENDPOINT    = "10.0.0.14:9000"
# MINIO_ACCESS_KEY  = "admin"
# MINIO_SECRET_KEY  = "7VwACQTZuijKZF1FfElM8okTi9CYMTM7"
# MINIO_BUCKET      = "annotated-frames"

# # ─────────────────────────────────────────────────────────────────────────────
# # STEP 1 — Build a fake frame (black 640×480 image with a white rectangle)
# # ─────────────────────────────────────────────────────────────────────────────
# def make_fake_frame_base64() -> str:
#     """Create a simple test image and return it as base64."""
#     img = np.zeros((480, 640, 3), dtype=np.uint8)          # black canvas
#     cv2.rectangle(img, (100, 100), (400, 350), (200, 200, 200), -1)  # grey box
#     cv2.putText(img, "TEST FRAME", (150, 230),
#                 cv2.FONT_HERSHEY_SIMPLEX, 1.2, (0, 0, 0), 3)
#     _, encoded = cv2.imencode(".jpg", img)
#     return base64.b64encode(encoded.tobytes()).decode("utf-8")


# # ─────────────────────────────────────────────────────────────────────────────
# # STEP 2 — Build the payload (matches your exact schema)
# # ─────────────────────────────────────────────────────────────────────────────
# PAYLOAD = {
#     "app_id":       "APP_123",
#     "device_id":    "12345",
#     "time_zone":    "UTC",
#     "frame_number": "001",
#     "objects": [
#         {
#             "tracker_id": 123,
#             "model_id":   1,
#             "class_id":   2,
#             "label":      "car",
#             "confidence": 0.7889634370803833,
#             "bbox": {
#                 "left":   100.0,
#                 "top":    100.0,
#                 "width":  300.0,
#                 "height": 250.0,
#             },
#             "mask": None,
#         },
#         {
#             "tracker_id": 456,
#             "model_id":   1,
#             "class_id":   0,
#             "label":      "person",
#             "confidence": 0.923,
#             "bbox": {
#                 "left":   420.0,
#                 "top":    80.0,
#                 "width":  100.0,
#                 "height": 200.0,
#             },
#             "mask": None,
#         },
#     ],
#     "frame_base64":       make_fake_frame_base64(),
#     "frame_readtime_utc": "2026-02-11 21:00:00",
# }


# # ─────────────────────────────────────────────────────────────────────────────
# # TEST A — Direct handler test (no RabbitMQ needed)
# # ─────────────────────────────────────────────────────────────────────────────
# def test_direct_handler():
#     """
#     Import and call vision_ai_handler() directly.
#     This bypasses RabbitMQ entirely — fastest way to test annotate + MinIO.
#     """
#     logger.info("━━━ TEST A: Direct handler test ━━━")
#     try:
#         # Temporarily patch sys.path so app.py imports work
#         sys.path.insert(0, ".")
#         from app import vision_ai_handler, minio_client as mc  # noqa: F401
#         logger.info("✔ Imported vision_ai_handler from app.py")
#     except ImportError as e:
#         logger.error("✘ Could not import app.py: %s", e)
#         logger.info("  → Make sure you run this script from the same folder as app.py")
#         return False

#     try:
#         vision_ai_handler(PAYLOAD)
#         logger.info("✔ vision_ai_handler() completed without exception")
#         return True
#     except Exception as e:
#         logger.error("✘ vision_ai_handler() raised: %s", e)
#         return False


# # ─────────────────────────────────────────────────────────────────────────────
# # TEST B — Publish to RabbitMQ (full pipeline test)
# # ─────────────────────────────────────────────────────────────────────────────
# def test_publish_to_rabbitmq():
#     logger.info("━━━ TEST B: Publish message to RabbitMQ ━━━")
#     try:
#         credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
#         params = pika.ConnectionParameters(
#             host=RABBITMQ_HOST,
#             port=RABBITMQ_PORT,
#             credentials=credentials,
#         )
#         connection = pika.BlockingConnection(params)
#         channel = connection.channel()

#         # Declare the same fanout exchange your app.py listens on
#         channel.exchange_declare(
#             exchange=EXCHANGE_NAME,
#             exchange_type="fanout",
#             durable=True,
#         )

#         # Publish the test payload
#         channel.basic_publish(
#             exchange=EXCHANGE_NAME,
#             routing_key="",
#             body=json.dumps(PAYLOAD).encode("utf-8"),
#         )

#         connection.close()
#         logger.info("✔ Message published to exchange '%s'", EXCHANGE_NAME)
#         logger.info("  → Make sure app.py is running to consume it")
#         return True

#     except Exception as e:
#         logger.error("✘ RabbitMQ publish failed: %s", e)
#         logger.info("  → Is RabbitMQ running? Check: sudo systemctl status rabbitmq-server")
#         return False


# # ─────────────────────────────────────────────────────────────────────────────
# # TEST C — Check MinIO for uploaded files
# # ─────────────────────────────────────────────────────────────────────────────
# def test_check_minio():
#     logger.info("━━━ TEST C: Check MinIO bucket for uploaded frames ━━━")
#     try:
#         client = Minio(
#             MINIO_ENDPOINT,
#             access_key=MINIO_ACCESS_KEY,
#             secret_key=MINIO_SECRET_KEY,
#             secure=False,
#         )

#         if not client.bucket_exists(MINIO_BUCKET):
#             logger.warning("✘ Bucket '%s' does not exist yet", MINIO_BUCKET)
#             return False

#         objects = list(client.list_objects(MINIO_BUCKET, recursive=True))

#         if not objects:
#             logger.warning("✘ Bucket '%s' is empty — no frames uploaded yet", MINIO_BUCKET)
#             return False

#         logger.info("✔ Found %d object(s) in bucket '%s':", len(objects), MINIO_BUCKET)
#         for obj in objects:
#             logger.info("    📁 %s  (%.1f KB)", obj.object_name, (obj.size or 0) / 1024)

#         return True

#     except Exception as e:
#         logger.error("✘ MinIO check failed: %s", e)
#         logger.info("  → Is MinIO running? Check: docker ps | grep minio")
#         return False


# # ─────────────────────────────────────────────────────────────────────────────
# # MAIN
# # ─────────────────────────────────────────────────────────────────────────────
# if __name__ == "__main__":
#     logger.info("╔══════════════════════════════════════════╗")
#     logger.info("║     Vision AI Pipeline – End-to-End Test ║")
#     logger.info("╚══════════════════════════════════════════╝")

#     results = {}

#     # Run all three tests
#     results["B_rabbitmq_publish"] = test_publish_to_rabbitmq()
#     results["C_minio_check"]      = test_check_minio()

#     # Summary
#     logger.info("")
#     logger.info("━━━ RESULTS ━━━")
#     for name, passed in results.items():
#         status = "✔ PASS" if passed else "✘ FAIL"
#         logger.info("  %s  %s", status, name)

#     logger.info("")
#     logger.info("NEXT STEPS:")
#     logger.info("  1. Make sure app.py is running  →  python app.py")
#     logger.info("  2. Run this test again          →  python test_pipeline.py")
#     logger.info("  3. Check MinIO dashboard        →  http://localhost:9001")
#     logger.info("     bucket: %s", MINIO_BUCKET)




import json
import requests

# Test payload
payload = {
    "app_id": "vision_batch_test_001",
    "device_id": "test_device_001",
    "command": "start",
    "trace_id": "test_trace_12345",
    "ENV": "LOCAL",
    "workspacename": "test_workspace",
    "projectname": "test_project",
    "environmentname": "dev",
    "pipelinetype": "batch",
    "executionid": "exec_001",
}

# Test start command
print("=" * 60)
print("Testing START command...")
print("=" * 60)

response = requests.post(
    "http://localhost:8003/api/1/1/verity/visionai/batch_annotation",
    json=payload,
    headers={"Content-Type": "application/json"}
)

print(f"\nStatus Code: {response.status_code}")
print(f"\nResponse:")
print(json.dumps(response.json(), indent=2))

if response.status_code == 200:
    print("\n✓ Scheduler started successfully!")
    
    # Wait a bit
    import time
    time.sleep(3)
    
    # Test status command
    print("\n" + "=" * 60)
    print("Testing STATUS command...")
    print("=" * 60)
    
    payload["command"] = "status"
    response = requests.post(
        "http://localhost:8003/api/1/1/verity/visionai/batch_annotation",
        json=payload,
        headers={"Content-Type": "application/json"}
    )
    
    print(f"\nStatus Code: {response.status_code}")
    print(f"\nResponse:")
    print(json.dumps(response.json(), indent=2))
    
    # Test stop command
    print("\n" + "=" * 60)
    print("Testing STOP command...")
    print("=" * 60)
    
    payload["command"] = "stop"
    response = requests.post(
        "http://localhost:8003/api/1/1/verity/visionai/batch_annotation",
        json=payload,
        headers={"Content-Type": "application/json"}
    )
    
    print(f"\nStatus Code: {response.status_code}")
    print(f"\nResponse:")
    print(json.dumps(response.json(), indent=2))
else:
    print(f"\n✗ Failed: {response.json()}")