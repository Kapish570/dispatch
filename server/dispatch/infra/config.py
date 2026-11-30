"""Налаштування з змінних середовища (compose.yaml, .env). Один образ запускає обидва процеси."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


INSTANCE = os.environ.get("INSTANCE", "local")

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://app:app@localhost:5432/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 10)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 2.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 5000)

CLIENT_ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8081")  # лише Web
API_TOKEN = os.environ.get("API_TOKEN", "dev-token")  # лише DPC

# DPC, ЛР1: черга, обробники, режим захисту спільного ресурсу (locked | unprotected)
QUEUE_CAPACITY = _int("QUEUE_CAPACITY", 50)
WORKERS = _int("WORKERS", 4)
RESOURCE_MODE = os.environ.get("RESOURCE_MODE", "locked")
# DPC, ЛР2: найбільша кількість процесів розрахунку
COMPUTE_PROCESSES = _int("COMPUTE_PROCESSES", 4)

PROBLEM_BASE = os.environ.get("PROBLEM_BASE", "https://example.edu/problems/")

FAULTS = os.environ.get("FAULTS", "off") == "on"
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")

# ---------- Web ЛР3–ЛР6 ----------
SESSION_TTL_S = _int("SESSION_TTL_S", 8 * 3600)  # строк дії сесії
TICKET_TTL_S = 30  # квиток WebSocket (О5.1)
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
GROUP_ID = os.environ.get("GROUP_ID", "worker")  # група споживачів обробника / кожного шлюзу
EXTERNAL_URL = os.environ.get("EXTERNAL_URL", "http://localhost:8090/dispatch")  # симулятор «зв'язок із командою»
EXTERNAL_TIMEOUT_S = _float("EXTERNAL_TIMEOUT_S", 10.0)
OUTBOX_BATCH = _int("OUTBOX_BATCH", 50)
PRIORITY_ENABLED = os.environ.get("PRIORITY_ENABLED", "on") == "on"  # прапорець функції ЛР6
DRAIN_S = _float("DRAIN_S", 3.0)  # скільки /ready віддає 503 перед зупинкою приймання (О6.3)

# ---------- DPC ЛР3–ЛР6 ----------
EXECUTION = os.environ.get("EXECUTION", "local")  # local — пул ЛР1, ray — задачі Ray (ЛР3)
IN_FLIGHT_LIMIT = _int("IN_FLIGHT_LIMIT", 8)
RAY_ADDRESS = os.environ.get("RAY_ADDRESS", "auto")
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://localhost:8000/internal/effects")
RECEIVER_DELAY_MS = _int("RECEIVER_DELAY_MS", 0)
RUNNER_URL = os.environ.get("RUNNER_URL", "http://localhost:8099")  # spark-runner
DATA_DIR = os.environ.get("DATA_DIR", "/data")
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")
ROLE_KEY = "/roles/team-dispatcher"
FENCING = os.environ.get("FENCING", "on") == "on"
