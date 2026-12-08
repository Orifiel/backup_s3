import concurrent.futures
import json
import logging
import os
import sys
from typing import AnyStr, Dict, List

from src.controllers.restore_controller import RestoreController
from src.domain.entity.execution_metrics import ExecutionMetrics
from src.infrastructure.aws.s3_adapter import S3Adapter


def _setup_logging() -> None:
    log_record_format = (
        "{asctime} [{levelname:<8}] {message} "
        "({name}:{filename}:{funcName}:{lineno})"
    )
    date_format = "%Y-%m-%d %H:%M:%S"
    logger_root = logging.getLogger()
    if not logger_root.handlers:
        list_log_handlers = [logging.StreamHandler(sys.stdout)]
    else:
        list_log_handlers = logger_root.handlers
    for handler in list_log_handlers:
        handler.setFormatter(
            logging.Formatter(log_record_format, date_format, style="{")
        )
        logger_root.setLevel(logging.INFO)


_setup_logging()
logger = logging.getLogger(__name__)


def lambda_handler(event: dict, context) -> Dict[AnyStr, object]:
    """
    Lambda entry point for S3 object restoration — MVP-3 (pipeline approach).

    Expected event payload:
    {
      "bucket":                  "my-bucket",          (required)
      "prefixes":                ["path/a/", ...],     (required, non-empty list)
      "date_from":               "2026-03-01T00:00:00", (optional, ISO-8601, any UTC offset)
      "date_to":                 "2026-03-20T23:59:59", (optional, ISO-8601, any UTC offset)
      "object_keys":             ["s3://my-bucket/path/to/obj.txt"],  (optional, exact-key allowlist)
      "skip_versioning_check":   true                   (optional, default false)
    }

    Returns:
    {
      "results": [
        {
          "prefix/": {
            "restored": 1000,
            "errors": 0,
            "api_calls": {"list_object_versions": 1, "delete_objects": 1}
          }
        }
      ],
      "metrics": { "start_time": ..., "duration_seconds": ..., ... }
    }
    """
    logger.info(f"Received event: {json.dumps(event)}")

    metrics = ExecutionMetrics()
    controller = RestoreController()

    # ── 1. Parse and validate event ──────────────────────────────────────────
    restore_request = controller.parse_event(event)

    # ── 2. Precondition: bucket must have versioning enabled ─────────────────
    # skip_versioning_check=true bypasses this call (~50ms) when the caller
    # already knows the bucket is versioned (normal production scenario).
    if not event.get("skip_versioning_check", False):
        controller.validate_versioning(S3Adapter(), restore_request.bucket)

    restore_results: List[Dict] = []

    # ── 3. Restore each prefix in parallel (one S3Adapter per thread) ────────
    # safe_workers é calculado em 3 etapas:
    #   1. mem_mb // 10  → proporcional à memória (256MB→25 | 10240MB→1024)
    #   2. len(prefixes) → nunca mais workers que prefixes
    #   3. MAX_WORKERS_CAP → teto absoluto para evitar throttle no S3
    #
    # Por que 50 e não 100?
    #   delete_objects(N itens) conta como N requests para o rate limit do S3,
    #   não como 1. Com ~500 DMs por página:
    #     50 workers × 500 = 25.000 ops/burst  → testado, 0 throttle (Wave 1)
    #    100 workers × 500 = 50.000 ops/burst  → throttle (Wave 3, 2026-04-09)
    #   Cada S3Adapter tem seu próprio boto3 client e token bucket do modo adaptive,
    #   portanto não há controle de rate compartilhado entre threads — o único
    #   controle efetivo é o número de workers.
    mem_mb          = int(os.environ.get("AWS_LAMBDA_FUNCTION_MEMORY_SIZE", 256))
    max_workers_cap = int(os.environ.get("MAX_WORKERS_CAP", 100))
    safe_workers    = max(1, min(len(restore_request.prefixes), mem_mb // 10, max_workers_cap))
    logger.info(
        f"Workers: {safe_workers} "
        f"(prefixes={len(restore_request.prefixes)}, mem={mem_mb}MB, cap={max_workers_cap}) | "
        f"Batches estimados: {-(-len(restore_request.prefixes) // safe_workers)}"
    )

    with concurrent.futures.ThreadPoolExecutor(max_workers=safe_workers) as executor:
        futures = {
            executor.submit(
                controller.restore_prefix,
                restore_request,
                prefix,
                metrics,
            ): prefix
            for prefix in restore_request.prefixes
        }
        for future in concurrent.futures.as_completed(futures):
            try:
                restore_results.append(future.result())
            except Exception as exc:
                failed_prefix = futures[future]
                logger.exception(
                    f"Unhandled error while restoring prefix {failed_prefix!r}: {exc}"
                )
                restore_results.append({failed_prefix: {"error": str(exc)}})
                metrics.add_errored()

    # ── 4. Finalise metrics and return ───────────────────────────────────────
    metrics.finish()

    logger.info(f"Restore Results: {json.dumps(restore_results)}")
    logger.info(f"Execution Metrics: {json.dumps(metrics.to_dict())}")

    return {
        "results": restore_results,
        "metrics": metrics.to_dict(),
    }
