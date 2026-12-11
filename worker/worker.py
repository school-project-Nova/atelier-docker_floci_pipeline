"""Worker du pipeline : consomme SQS, analyse les fichiers S3 et écrit dans DynamoDB."""

import hashlib
import json
import logging
import os
import signal
import time
from datetime import UTC, datetime

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from prometheus_client import Counter, Histogram, start_http_server

BUCKET_NAME = os.environ.get("BUCKET_NAME", "uploads")
QUEUE_NAME = os.environ.get("QUEUE_NAME", "jobs")
TABLE_NAME = os.environ.get("TABLE_NAME", "results")
METRICS_PORT = int(os.environ.get("METRICS_PORT", "9100"))
SECRETS_DIR = os.environ.get("SECRETS_DIR", "/run/secrets")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s worker %(levelname)s %(message)s",
)
log = logging.getLogger("worker")

JOBS_PROCESSED = Counter(
    "jobs_processed_total",
    "Nombre de jobs traités avec succès",
)
JOBS_FAILED = Counter(
    "jobs_failed_total",
    "Nombre de jobs en échec",
)
PROCESSING_SECONDS = Histogram(
    "job_processing_seconds",
    "Durée de traitement d'un job",
)


class PermanentError(Exception):
    """Erreur définitive : le message ne pourra pas réussir lors d'une nouvelle tentative."""


running = True


def stop(signum, _frame):
    """À l'arrêt, termine le message en cours puis sort de la boucle."""
    global running
    log.info("signal %s reçu, arrêt après le message en cours", signum)
    running = False


def read_secret(name, env_var):
    """Lit un Docker secret, ou utilise la variable d'environnement en repli."""
    try:
        with open(os.path.join(SECRETS_DIR, name), encoding="utf-8") as secret_file:
            return secret_file.read().strip()
    except FileNotFoundError:
        return os.environ.get(env_var)


def aws(service, kind="client"):
    """Crée un client ou une ressource boto3 pointant vers Floci."""
    factory = boto3.client if kind == "client" else boto3.resource
    return factory(
        service,
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL"),
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=read_secret(
            "aws_access_key_id",
            "AWS_ACCESS_KEY_ID",
        ),
        aws_secret_access_key=read_secret(
            "aws_secret_access_key",
            "AWS_SECRET_ACCESS_KEY",
        ),
        config=Config(
            connect_timeout=2,
            read_timeout=15,
            retries={"max_attempts": 2},
        ),
    )


def compute_stats(data):
    """Calcule les statistiques du contenu du fichier, fourni sous forme d'octets."""
    text = data.decode("utf-8", errors="replace")
    return {
        "lines": len(text.splitlines()),
        "words": len(text.split()),
        "bytes": len(data),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def process(body, s3, table):
    """Traite un message SQS. Lève PermanentError si le fichier n'existe pas."""
    payload = json.loads(body)
    job_id = payload["job_id"]
    bucket = payload["bucket"]
    key = payload["key"]

    try:
        response = s3.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code")
        if error_code in {"NoSuchKey", "404", "NotFound"}:
            raise PermanentError(f"Fichier introuvable : {key}") from exc
        raise

    data = response["Body"].read()
    item = {
        "job_id": job_id,
        "status": "DONE",
        **compute_stats(data),
        "filename": key.rsplit("/", 1)[-1],
        "processed_at": datetime.now(UTC).isoformat(),
    }
    table.put_item(Item=item)


def handle(message, sqs, queue_url, s3, table):
    """Traite un message : succès, échec définitif ou remise en file pour retry."""
    receipt = message.get("ReceiptHandle")
    body = message.get("Body", "")
    started = time.monotonic()

    def retry_message():
        """Rend le message visible pour une nouvelle tentative SQS."""
        if not receipt:
            return
        try:
            sqs.change_message_visibility(
                QueueUrl=queue_url,
                ReceiptHandle=receipt,
                VisibilityTimeout=0,
            )
        except Exception:  # noqa: BLE001
            log.exception("Impossible de rendre le message à nouveau visible")

    try:
        process(body, s3, table)

    except PermanentError as exc:
        try:
            payload = json.loads(body)
            table.put_item(
                Item={
                    "job_id": payload["job_id"],
                    "status": "FAILED",
                    "error": str(exc),
                    "processed_at": datetime.now(UTC).isoformat(),
                }
            )
            sqs.delete_message(
                QueueUrl=queue_url,
                ReceiptHandle=receipt,
            )
            JOBS_FAILED.inc()
        except Exception:  # noqa: BLE001
            JOBS_FAILED.inc()
            log.exception("Impossible d'enregistrer l'échec définitif")
            retry_message()

    except Exception:  # noqa: BLE001
        JOBS_FAILED.inc()
        log.exception("Erreur pendant le traitement ; le message sera retenté")
        retry_message()

    else:
        try:
            sqs.delete_message(
                QueueUrl=queue_url,
                ReceiptHandle=receipt,
            )
            JOBS_PROCESSED.inc()
        except Exception:  # noqa: BLE001
            JOBS_FAILED.inc()
            log.exception("Impossible de supprimer le message après traitement")
            retry_message()

    finally:
        PROCESSING_SECONDS.observe(time.monotonic() - started)


def get_queue_url(sqs):
    """Attend que la queue existe, par exemple si l'initialisation est en retard."""
    while running:
        try:
            return sqs.get_queue_url(QueueName=QUEUE_NAME)["QueueUrl"]
        except Exception as exc:  # noqa: BLE001
            log.warning(
                "queue %s indisponible (%s), nouvel essai dans 2 s",
                QUEUE_NAME,
                exc,
            )
            time.sleep(2)
    return None


def main():
    """Démarre les métriques et consomme les messages SQS."""
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    start_http_server(METRICS_PORT)

    sqs = aws("sqs")
    s3 = aws("s3")
    table = aws("dynamodb", "resource").Table(TABLE_NAME)

    queue_url = get_queue_url(sqs)
    log.info("en écoute sur %s, métriques sur :%d", queue_url, METRICS_PORT)

    while running:
        try:
            response = sqs.receive_message(
                QueueUrl=queue_url,
                WaitTimeSeconds=10,
                MaxNumberOfMessages=5,
            )
            for message in response.get("Messages", []):
                handle(message, sqs, queue_url, s3, table)
        except Exception:  # noqa: BLE001
            log.exception("Erreur lors de la lecture de SQS")
            if running:
                time.sleep(2)

    log.info("arrêt propre")


if __name__ == "__main__":
    main()
