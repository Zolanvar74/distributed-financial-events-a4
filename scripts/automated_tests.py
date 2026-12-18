#!/usr/bin/env python3
"""Windows-friendly end-to-end test runner for Assignment 4.

Uses only the Python standard library and the existing Minikube/Kafka/PostgreSQL
workloads. It does not delete namespaces, PVCs, or database rows.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import shutil
import socket
import subprocess
import sys
import threading
import time
import zipfile
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
NAMESPACE = "banking-a4"
TOPIC = "financial-events"
DLQ_TOPIC = "financial-events-dlq"
GROUPS = ("analytics-group", "fraud-group")


def utc_stamp() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")


class TeeStream:
    """Mirror terminal output to a UTF-8 evidence transcript."""

    def __init__(self, terminal, logfile):
        self.terminal = terminal
        self.logfile = logfile
        self.lock = threading.RLock()
        self.encoding = getattr(terminal, "encoding", "utf-8")

    def write(self, text):
        if not text:
            return 0
        with self.lock:
            self.terminal.write(text)
            self.logfile.write(text)
            self.terminal.flush()
            self.logfile.flush()
        return len(text)

    def flush(self):
        with self.lock:
            self.terminal.flush()
            self.logfile.flush()

    def isatty(self):
        return getattr(self.terminal, "isatty", lambda: False)()

    def fileno(self):
        return self.terminal.fileno()


class TestFailure(RuntimeError):
    pass


class TestSkipped(RuntimeError):
    pass


class Assignment4TestRunner:
    def __init__(self, suite: str, only_test: str | None = None):
        self.suite = suite
        self.only_test = only_test
        self.run_id = utc_stamp()
        self.evidence_root = ROOT / "evidence"
        self.evidence_dir = self.evidence_root / f"video-demo-{self.run_id}"
        self.evidence_dir.mkdir(parents=True, exist_ok=True)
        self.command_dir = self.evidence_dir / "commands"
        self.snapshots_dir = self.evidence_dir / "snapshots"
        self.live_dir = self.evidence_dir / "live"
        self.tests_dir = self.evidence_dir / "tests"
        self.source_dir = self.evidence_dir / "source-snapshot"
        for folder in (self.command_dir, self.snapshots_dir, self.live_dir, self.tests_dir, self.source_dir):
            folder.mkdir(parents=True, exist_ok=True)
        self.results: list[tuple[str, str, str]] = []
        self.command_counter = 0
        self.stage_counter = 0
        self.total_stages = 1 if only_test else (7 if suite == "all" else (6 if suite == "core" else 1))
        self.video_mode = True
        self.port = self._find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.port_forward: subprocess.Popen[str] | None = None
        self.port_forward_log = self.live_dir / "producer-port-forward.log"
        self._port_forward_handle = None
        self._console_log_handle = None
        self._stdout_original = None
        self._stderr_original = None
        self._summary_written = False
        self.started_at = datetime.now().astimezone()
        self.log_watchers = []
        self.evidence_zip = self.evidence_root / f"assignment4-video-evidence-{self.run_id}.zip"

    def _install_console_capture(self) -> None:
        self._console_log_handle = (self.evidence_dir / "console-transcript.log").open(
            "w", encoding="utf-8", buffering=1
        )
        self._stdout_original = sys.stdout
        self._stderr_original = sys.stderr
        sys.stdout = TeeStream(self._stdout_original, self._console_log_handle)
        sys.stderr = TeeStream(self._stderr_original, self._console_log_handle)

    def _restore_console_capture(self) -> None:
        if self._stdout_original is not None:
            sys.stdout.flush()
            sys.stdout = self._stdout_original
        if self._stderr_original is not None:
            sys.stderr.flush()
            sys.stderr = self._stderr_original
        if self._console_log_handle is not None:
            self._console_log_handle.flush()
            self._console_log_handle.close()
            self._console_log_handle = None

    @staticmethod
    def _clock() -> str:
        return datetime.now().strftime("%H:%M:%S")

    def progress(self, message: str) -> None:
        print(f"[{self._clock()}] [LIVE] {message}", flush=True)

    def show_output(self, title: str, output: str, max_lines: int = 40) -> None:
        if not output.strip():
            return
        lines = output.rstrip().splitlines()
        print(f"\n--- {title} ({len(lines)} line(s)) ---")
        if len(lines) > max_lines:
            print(f"... showing last {max_lines} lines; complete output is saved in evidence ...")
            lines = lines[-max_lines:]
        for line in lines:
            print(line)
        print(f"--- END {title} ---\n")

    def _start_live_load(self, count: int, interval: float, label: str):
        log_path = self.live_dir / f"{label}.log"
        command = [
            sys.executable, str(ROOT / "scripts" / "load.py"),
            "--base-url", self.base_url,
            "--count", str(count),
            "--interval", str(interval),
        ]
        self.progress(f"Starting producer workload: {count} event(s), interval={interval}s.")
        proc = subprocess.Popen(
            command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace", bufsize=1,
        )

        def copy_output():
            acknowledged = 0
            with log_path.open("w", encoding="utf-8") as handle:
                handle.write(f"COMMAND: {self._display_command(command)}\n\n")
                if proc.stdout is not None:
                    for line in proc.stdout:
                        handle.write(line)
                        handle.flush()
                        clean = line.rstrip()
                        if clean.startswith("ACK "):
                            acknowledged += 1
                            if acknowledged == 1 or acknowledged % 25 == 0 or acknowledged == count:
                                self.progress(f"{label}: Producer ACK progress {acknowledged}/{count}.")
                        elif clean.startswith(("RETRY ", "FAILED ", "LOAD_FINISHED ")):
                            print(f"[LOAD] {clean}", flush=True)
            self.progress(f"Full load log saved: {log_path}")

        reader = threading.Thread(target=copy_output, name=f"load-log-{label}", daemon=True)
        reader.start()
        return proc, log_path, reader

    def _wait_live_load(self, proc, reader, timeout: int, label: str) -> int:
        try:
            exit_code = proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
            reader.join(timeout=10)
            raise TestFailure(f"{label} load generator timed out after {timeout}s.") from exc
        reader.join(timeout=15)
        if reader.is_alive():
            raise TestFailure(f"{label} log reader did not finish; inspect the evidence log.")
        return exit_code

    def start_live_log_watchers(self, stage_label: str) -> None:
        """Follow Analytics and Fraud logs during each experiment and save the full stream."""
        if not self.video_mode:
            return
        self.stop_live_log_watchers()
        self.log_watchers = []
        for role, selector in (
            ("analytics", "app=analytics-consumer"),
            ("fraud", "app=fraud-consumer"),
        ):
            log_path = self.live_dir / f"{stage_label}-{role}-follow.log"
            command = [
                "minikube", "kubectl", "--", "-n", NAMESPACE,
                "logs", "-f", "-l", selector, "--prefix", "--since=1s",
                "--max-log-requests=10",
            ]
            try:
                proc = subprocess.Popen(
                    command, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    text=True, encoding="utf-8", errors="replace", bufsize=1,
                )
            except Exception as exc:
                self.progress(f"Could not start {role} live log follower: {exc}")
                continue

            state = {"shown": 0, "processed": 0, "path": log_path, "proc": proc, "thread": None}

            def reader(role_name=role, state_obj=state, process=proc, command_args=command):
                with state_obj["path"].open("w", encoding="utf-8") as handle:
                    handle.write(f"COMMAND: {self._display_command(command_args)}\n\n")
                    if process.stdout is not None:
                        for line in process.stdout:
                            handle.write(line)
                            handle.flush()
                            clean = line.rstrip()
                            interesting = any(token in clean for token in (
                                "PROCESSED", "OFFSET_COMMITTED", "PARTITION_ASSIGNMENT",
                                "SENT_TO_DLQ", "duplicate_skipped", "ERROR", "WARNING",
                            ))
                            if "PROCESSED" in clean:
                                state_obj["processed"] += 1
                            if interesting and state_obj["shown"] < 35:
                                print(f"[LIVE-LOG {role_name}] {clean}", flush=True)
                                state_obj["shown"] += 1
                self.progress(
                    f"{role_name} live log stream saved: {state_obj['path']} "
                    f"(processed log lines observed={state_obj['processed']})."
                )

            thread = threading.Thread(target=reader, name=f"follow-{stage_label}-{role}", daemon=True)
            state["thread"] = thread
            self.log_watchers.append(state)
            thread.start()
        self.progress("Live Consumer log followers started; key processing/commit/DLQ lines will appear below.")

    def stop_live_log_watchers(self) -> None:
        for state in getattr(self, "log_watchers", []):
            proc = state.get("proc")
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
            thread = state.get("thread")
            if thread is not None:
                thread.join(timeout=8)
        self.log_watchers = []

    def _capture_source_snapshot(self) -> None:
        """Copy relevant source/config files; redact local Secret values."""
        files = [
            "README.md", "Dockerfile", "requirements.txt",
            "run-complete-suite.cmd", "run-video-demo.cmd", "run-required-tests.cmd",
            "run-bonus-tests.cmd", "run-test-01.cmd", "setup-minikube.cmd",
            "docs/راهنمای-ضبط-ویدئو-و-شواهد.md",
            "app/__init__.py", "app/admin.py", "app/config.py", "app/consumer.py",
            "app/db.py", "app/producer.py", "app/schemas.py",
            "scripts/automated_tests.py", "scripts/demo.py", "scripts/load.py",
            "scripts/ordering.py", "scripts/replay.py",
            "kafka/Dockerfile", "kafka/entrypoint.sh",
            "k8s/applications.yaml", "k8s/kafka.yaml", "k8s/kafka-topics-job.yaml",
            "k8s/kustomization.yaml", "k8s/namespace.yaml", "k8s/postgres.yaml",
        ]
        for relative in files:
            source = ROOT / relative
            if source.is_file():
                target = self.source_dir / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, target)
                if relative == "app/config.py":
                    copied = target.read_text(encoding="utf-8")
                    copied = copied.replace("local-dev-change-me", "***REDACTED***")
                    target.write_text(copied, encoding="utf-8")
        config = ROOT / "k8s" / "config.yaml"
        if config.is_file():
            text = config.read_text(encoding="utf-8")
            text = re.sub(r'(?m)^(\s*POSTGRES_PASSWORD:\s*).+$', r'\1"***REDACTED***"', text)
            text = re.sub(r'(?m)^(\s*DATABASE_URL:\s*).+$', r'\1"postgresql://***REDACTED***@postgres:5432/banking"', text)
            target = self.source_dir / "k8s" / "config.yaml.redacted"
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text, encoding="utf-8")
        self.progress("Source snapshot saved; local Secret values are redacted in the evidence copy.")

    def _write_run_metadata(self) -> None:
        lines = [
            "ASSIGNMENT 4 - VIDEO / EVIDENCE RUN METADATA",
            f"Run ID: {self.run_id}",
            f"Started (local): {self.started_at.isoformat(timespec='seconds')}",
            f"Finished (local): {datetime.now().astimezone().isoformat(timespec='seconds')}",
            f"Suite: {self.suite}",
            f"Namespace: {NAMESPACE}",
            f"Project directory: {ROOT}",
            f"Host OS: {platform.platform()}",
            f"Python: {sys.version}",
            f"Python executable: {sys.executable}",
            f"Producer URL: {self.base_url}",
            "Safety: this runner does not delete the namespace, PVCs or PostgreSQL rows.",
            "Mutating actions: Test 02 deletes one Analytics Pod; Test 06 resets Analytics offsets after YES; Bonus scales Kafka 3 -> 2 -> 3 after YES.",
            "Evidence is captured from live command output; no PASS result is pre-populated.",
            "",
        ]
        (self.evidence_dir / "RUN-METADATA.txt").write_text("\n".join(lines), encoding="utf-8")

    def capture_snapshot(self, label: str, *, include_logs: bool = True, include_broker_logs: bool = False) -> None:
        folder = self.snapshots_dir / label
        folder.mkdir(parents=True, exist_ok=True)
        self.progress(f"Collecting evidence snapshot: {label}")
        commands = [
            ("minikube-version", ["minikube", "version"], 60, True),
            ("kubectl-version", ["minikube", "kubectl", "--", "version"], 60, True),
            ("docker-version", ["docker", "version"], 60, False),
            ("minikube-status", ["minikube", "status"], 60, True),
            ("nodes", ["minikube", "kubectl", "--", "get", "nodes", "-o", "wide"], 60, True),
            ("pods", ["minikube", "kubectl", "--", "-n", NAMESPACE, "get", "pods", "-o", "wide"], 60, True),
            ("deployments", ["minikube", "kubectl", "--", "-n", NAMESPACE, "get", "deployments", "-o", "wide"], 60, False),
            ("statefulsets", ["minikube", "kubectl", "--", "-n", NAMESPACE, "get", "statefulsets", "-o", "wide"], 60, False),
            ("services", ["minikube", "kubectl", "--", "-n", NAMESPACE, "get", "services", "-o", "wide"], 60, False),
            ("pvc", ["minikube", "kubectl", "--", "-n", NAMESPACE, "get", "pvc"], 60, True),
            ("events", ["minikube", "kubectl", "--", "-n", NAMESPACE, "get", "events", "--sort-by=.lastTimestamp"], 60, False),
            ("topic-main", ["minikube", "kubectl", "--", "-n", NAMESPACE, "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka-bootstrap:9092", "--describe", "--topic", TOPIC], 60, True),
            ("topic-dlq", ["minikube", "kubectl", "--", "-n", NAMESPACE, "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka-bootstrap:9092", "--describe", "--topic", DLQ_TOPIC], 60, False),
            ("group-analytics", ["minikube", "kubectl", "--", "-n", NAMESPACE, "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka-bootstrap:9092", "--describe", "--group", "analytics-group"], 60, True),
            ("group-fraud", ["minikube", "kubectl", "--", "-n", NAMESPACE, "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "kafka-bootstrap:9092", "--describe", "--group", "fraud-group"], 60, True),
            ("database-verification", ["minikube", "kubectl", "--", "-n", NAMESPACE, "exec", "deployment/producer", "--", "python", "-m", "app.admin", "verify"], 60, True),
        ]
        for name, command, timeout, display in commands:
            try:
                output = self.run_cmd(command, label=f"snapshot-{label}-{name}", timeout=timeout, check=False)
            except Exception as exc:
                output = f"EVIDENCE CAPTURE ERROR: {exc}\n"
            (folder / f"{name}.txt").write_text(output, encoding="utf-8")
            if display:
                self.show_output(f"{label} / {name}", output, max_lines=32)

        if include_logs:
            log_commands = [
                ("analytics-consumer-logs", ["minikube", "kubectl", "--", "-n", NAMESPACE, "logs", "-l", "app=analytics-consumer", "--prefix", "--since=10m", "--tail=100"]),
                ("fraud-consumer-logs", ["minikube", "kubectl", "--", "-n", NAMESPACE, "logs", "-l", "app=fraud-consumer", "--prefix", "--since=10m", "--tail=100"]),
                ("producer-logs", ["minikube", "kubectl", "--", "-n", NAMESPACE, "logs", "deployment/producer", "--since=10m", "--tail=60"]),
            ]
            if include_broker_logs:
                for broker in ("kafka-0", "kafka-1", "kafka-2"):
                    log_commands.append((f"{broker}-logs", ["minikube", "kubectl", "--", "-n", NAMESPACE, "logs", broker, "--since=10m", "--tail=100"]))
            for name, command in log_commands:
                try:
                    output = self.run_cmd(command, label=f"snapshot-{label}-{name}", timeout=90, check=False)
                except Exception as exc:
                    output = f"EVIDENCE CAPTURE ERROR: {exc}\n"
                (folder / f"{name}.txt").write_text(output, encoding="utf-8")
                self.show_output(f"{label} / {name}", output, max_lines=24)

    def _write_evidence_readme(self) -> None:
        guide = f"""# راهنمای پوشه شواهد و ضبط ویدئو

شناسه اجرا: `{self.run_id}`

## محتویات
- `console-transcript.log`: متن کامل خروجی CMD در همین اجرای واقعی.
- `SUMMARY.txt` و `SUMMARY.md`: نتیجه PASS / FAIL / SKIP.
- `RESULTS.csv`: نتایج ساخت‌یافته برای Excel.
- `RUN-METADATA.txt`: نسخه Python، سیستم میزبان، زمان اجرا و تنظیمات اجرا.
- `commands/`: فرمان‌ها و خروجی کامل هر فرمان.
- `snapshots/`: وضعیت Kubernetes، Podها، PVCها، Kafka Topics، Consumer Groups و PostgreSQL در نقاط مختلف.
- `live/`: لاگ کامل ACKهای Producer و Port Forward؛ در کنسول پیشرفت ACKها به‌صورت زنده نمایش داده می‌شود.
- `source-snapshot/`: کپی سورس‌های استفاده‌شده؛ مقادیر Secret محلی در نسخه شواهد Redact شده‌اند.
- `MANIFEST-SHA256.txt`: هش SHA-256 فایل‌ها برای کنترل یکپارچگی.

## پیشنهاد برای ارائه ویدئویی
1. `console-transcript.log` را از Pre-flight شروع کنید.
2. `snapshots/00-preflight` را نشان دهید: سه Broker، PostgreSQL، Producer، چهار Consumer، PVCها و Topicها.
3. هنگام بار، خطوط `[LIVE] Producer ACK progress` و فایل کامل ACK را نشان دهید.
4. در Test 02 حذف Pod و ساخته‌شدن Pod جایگزین را نشان دهید.
5. در Test 03 رکورد Deduplication و در Test 05 پیام DLQ را نشان دهید.
6. در Test 06 پیام تأیید Offset Reset را نمایش دهید.
7. در Bonus، Snapshotهای حین خرابی و پس از بازیابی Broker را مقایسه کنید.
8. پایان کار `SUMMARY.txt` و فایل ZIP شواهد را نشان دهید.

این پوشه فقط خروجی‌های جمع‌آوری‌شده از همین اجرای واقعی را دارد. ویدئو و Screenshot صفحه را جداگانه با ابزار ضبط صفحه ویندوز ذخیره کنید.
"""
        (self.evidence_dir / "README-EVIDENCE-FA.md").write_text(guide, encoding="utf-8")
        tests_index = """# Test evidence index

| Stage | Primary evidence |
|---|---|
| 01 Parallel Consumer Processing | `live/01-parallel-load.log`, `snapshots/01-parallel-consumer-processing/` |
| 02 Consumer Failure and Rebalancing | `live/02-failure-load.log`, `live/02-recovery-load.log`, `snapshots/02-consumer-pod-failure-and-rebalancing/` |
| 03 Replay and Deduplication | command records `03-*`, consumer logs in the stage snapshot |
| 04 Partition Ordering | `commands/` record `04-order-db-rows`, stage snapshot |
| 05 Invalid Event and DLQ | `commands/` record `05-inspect-dlq-payloads`, stage snapshot |
| 06 Offset Restart | `commands/` record `06-reset-analytics-offsets-to-earliest`, stage snapshot |
| BONUS Broker Failure and Recovery | `live/bonus-broker-load.log`, topic ISR records, broker logs in the bonus snapshot |

`console-transcript.log` is the chronological recording of the entire CMD session. Folder names may have `-FAILED` appended if a stage did not pass.
"""
        (self.tests_dir / "INDEX.md").write_text(tests_index, encoding="utf-8")

    def _finalize_evidence(self) -> None:
        try:
            self._write_run_metadata()
            self._write_evidence_readme()
            self._capture_source_snapshot()
            print(f"\n[EVIDENCE PACKAGING] Folder: {self.evidence_dir}")
            print(f"[EVIDENCE PACKAGING] ZIP target: {self.evidence_zip}")
            manifest = self.evidence_dir / "MANIFEST-SHA256.txt"
            entries = []
            for path in sorted(self.evidence_dir.rglob("*")):
                if path.is_file() and path.name != manifest.name:
                    digest = hashlib.sha256(path.read_bytes()).hexdigest()
                    entries.append(f"{digest}  {path.relative_to(self.evidence_dir).as_posix()}")
            manifest.write_text("\n".join(entries) + "\n", encoding="utf-8")
            self.evidence_root.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(self.evidence_zip, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
                for path in self.evidence_dir.rglob("*"):
                    if path.is_file():
                        archive.write(path, Path(self.evidence_dir.name) / path.relative_to(self.evidence_dir))
            (self.evidence_root / "LATEST-RUN.txt").write_text(
                f"Latest run folder: {self.evidence_dir}\nEvidence archive: {self.evidence_zip}\n",
                encoding="utf-8",
            )
            # Do not append more lines to console-transcript.log after hashing it.
        except Exception as exc:
            print(f"[WARN] Evidence packaging did not finish completely: {exc}")

    @staticmethod
    def _find_free_port() -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.bind(("127.0.0.1", 0))
            return int(sock.getsockname()[1])

    @staticmethod
    def _display_command(args: list[str]) -> str:
        if os.name == "nt":
            return subprocess.list2cmdline(args)
        return " ".join(args)

    def _record(self, label: str, command: str, output: str) -> None:
        self.command_counter += 1
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "-", label).strip("-") or "command"
        filename = f"{self.command_counter:03d}-{safe}.txt"
        payload = f"COMMAND:\n{command}\n\nOUTPUT:\n{output}\n"
        (self.evidence_dir / filename).write_text(payload, encoding="utf-8")
        (self.command_dir / filename).write_text(payload, encoding="utf-8")

    def run_cmd(
        self,
        args: list[str],
        *,
        label: str,
        timeout: int = 90,
        check: bool = True,
        record: bool = True,
        show: bool = False,
    ) -> str:
        command = self._display_command(args)
        try:
            proc = subprocess.run(
                args,
                cwd=ROOT,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=timeout,
            )
            output = (proc.stdout or "") + (proc.stderr or "")
            if record:
                self._record(label, command, output)
            if show and output.strip():
                print(output.rstrip())
            if check and proc.returncode != 0:
                raise TestFailure(
                    f"Command failed (exit={proc.returncode}): {command}\n"
                    f"{output[-3000:]}"
                )
            return output
        except subprocess.TimeoutExpired as exc:
            partial = exc.stdout or ""
            if isinstance(partial, bytes):
                partial = partial.decode("utf-8", errors="replace")
            if record:
                self._record(label, command, f"TIMEOUT after {timeout}s\n{partial}")
            raise TestFailure(f"Command timed out after {timeout}s: {command}") from exc
        except FileNotFoundError as exc:
            raise TestFailure(
                f"Required command was not found: {args[0]}. Check PATH and install prerequisites."
            ) from exc

    def k(self, *args: str, label: str, timeout: int = 90, record: bool = True, show: bool = False) -> str:
        return self.run_cmd(
            ["minikube", "kubectl", "--", *args],
            label=label,
            timeout=timeout,
            record=record,
            show=show,
        )

    def k_ns(self, *args: str, label: str, timeout: int = 90, record: bool = True, show: bool = False) -> str:
        return self.k("-n", NAMESPACE, *args, label=label, timeout=timeout, record=record, show=show)

    def _psql(self, sql: str, label: str = "postgres-query") -> str:
        return self.k_ns(
            "exec", "postgres-0", "--", "sh", "-c",
            'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "$1"',
            "sh", sql,
            label=label,
            timeout=60,
        ).strip()

    def db_counts(self, label: str = "database-counts") -> tuple[int, int]:
        sql = (
            "SELECT (SELECT COUNT(*) FROM analytics_events)::text || '|' || "
            "(SELECT COUNT(*) FROM fraud_events)::text;"
        )
        output = self._psql(sql, label)
        match = re.search(r"(\d+)\|(\d+)", output)
        if not match:
            raise TestFailure(f"Could not parse PostgreSQL counts: {output!r}")
        return int(match.group(1)), int(match.group(2))

    def db_event_count(self, table: str, event_id: str, label: str) -> int:
        if table not in {"analytics_events", "fraud_events"}:
            raise ValueError("Unsupported table")
        sql = f"SELECT COUNT(*) FROM {table} WHERE event_id = '{event_id}';"
        output = self._psql(sql, label)
        match = re.search(r"\b(\d+)\b", output)
        if not match:
            raise TestFailure(f"Could not parse event count from PostgreSQL: {output!r}")
        return int(match.group(1))

    def db_order_rows(self, prefix: str) -> list[tuple[str, str, int, int]]:
        sql = (
            "SELECT account_id || '|' || event_id || '|' || kafka_partition::text || '|' || "
            f"kafka_offset::text FROM analytics_events WHERE event_id LIKE '{prefix}%' "
            "ORDER BY account_id, kafka_offset;"
        )
        output = self._psql(sql, "ordering-database-rows")
        rows: list[tuple[str, str, int, int]] = []
        for line in output.splitlines():
            parts = line.strip().split("|")
            if len(parts) == 4:
                rows.append((parts[0], parts[1], int(parts[2]), int(parts[3])))
        return rows

    def get_pods(self, selector: str) -> list[dict[str, Any]]:
        output = self.k_ns(
            "get", "pods", "-l", selector, "-o", "json",
            label=f"pods-{selector.replace('=', '-')}",
            record=False,
        )
        try:
            return json.loads(output).get("items", [])
        except json.JSONDecodeError as exc:
            raise TestFailure(f"Could not parse Pod JSON for selector {selector}: {output[:1000]}") from exc

    @staticmethod
    def pod_ready(pod: dict[str, Any]) -> bool:
        if pod.get("metadata", {}).get("deletionTimestamp"):
            return False
        if pod.get("status", {}).get("phase") != "Running":
            return False
        statuses = pod.get("status", {}).get("containerStatuses") or []
        return bool(statuses) and all(s.get("ready", False) for s in statuses)

    def ready_pods(self, selector: str) -> list[dict[str, Any]]:
        return [p for p in self.get_pods(selector) if self.pod_ready(p)]

    def wait_pods(self, selector: str, count: int, timeout: int = 180) -> list[dict[str, Any]]:
        deadline = time.time() + timeout
        last: list[dict[str, Any]] = []
        last_notice = 0.0
        while time.time() < deadline:
            last = self.ready_pods(selector)
            if len(last) == count:
                self.progress(f"READY: {selector} {count}/{count} Pod(s).")
                return last
            if time.time() - last_notice >= 12:
                self.progress(f"WAITING: {selector} {len(last)}/{count} Pod(s) Ready.")
                last_notice = time.time()
            time.sleep(3)
        names = [p.get("metadata", {}).get("name") for p in last]
        raise TestFailure(
            f"Timed out waiting for {count} Ready Pods matching {selector}; ready={names}"
        )

    def group_output(self, group: str, label: str | None = None, record: bool = True) -> str:
        return self.k_ns(
            "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", "kafka-bootstrap:9092", "--describe", "--group", group,
            label=label or f"group-{group}", record=record,
        )

    @staticmethod
    def parse_group(output: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for line in output.splitlines():
            parts = line.split()
            if len(parts) >= 9 and parts[1] == TOPIC and parts[2].isdigit():
                try:
                    rows.append(
                        {
                            "group": parts[0],
                            "partition": int(parts[2]),
                            "current": int(parts[3]),
                            "end": int(parts[4]),
                            "lag": int(parts[5]),
                            "consumer_id": parts[6],
                            "host": parts[7],
                        }
                    )
                except ValueError:
                    continue
        return rows

    def wait_group_members(
        self, group: str, expected_members: int, timeout: int = 90
    ) -> tuple[str, list[dict[str, Any]]]:
        deadline = time.time() + timeout
        last_output = ""
        last_rows: list[dict[str, Any]] = []
        last_notice = 0.0
        while time.time() < deadline:
            last_output = self.group_output(group, record=False)
            last_rows = self.parse_group(last_output)
            members = {r["consumer_id"] for r in last_rows}
            partitions = {r["partition"] for r in last_rows}
            if len(members) == expected_members and partitions == {0, 1, 2}:
                self.progress(f"Consumer group {group}: {len(members)} member(s), partitions={sorted(partitions)}.")
                return last_output, last_rows
            if time.time() - last_notice >= 15:
                self.progress(f"WAITING: {group} members={len(members)}/{expected_members}; partitions={sorted(partitions)}.")
                last_notice = time.time()
            time.sleep(3)
        raise TestFailure(
            f"Group {group} did not settle to {expected_members} member(s). "
            f"Last rows={last_rows}; output={last_output[-1500:]}"
        )

    def wait_group_lag_zero(self, group: str, timeout: int = 300) -> tuple[str, list[dict[str, Any]]]:
        deadline = time.time() + timeout
        last_output = ""
        last_rows: list[dict[str, Any]] = []
        last_notice = 0.0
        while time.time() < deadline:
            last_output = self.group_output(group, record=False)
            last_rows = self.parse_group(last_output)
            partitions = {r["partition"] for r in last_rows}
            if partitions == {0, 1, 2} and all(r["lag"] == 0 for r in last_rows):
                self.progress(f"CAUGHT UP: {group} partitions={sorted(partitions)}, LAG=0.")
                return last_output, last_rows
            if time.time() - last_notice >= 15:
                lag_total = sum(r["lag"] for r in last_rows)
                self.progress(f"WAITING: {group} total LAG={lag_total}; partitions={sorted(partitions)}.")
                last_notice = time.time()
            time.sleep(3)
        raise TestFailure(
            f"Group {group} did not reach LAG=0. Last rows={last_rows}; "
            f"output={last_output[-1500:]}"
        )

    def topic_description(self, topic: str, label: str) -> str:
        return self.k_ns(
            "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server", "kafka-bootstrap:9092", "--describe", "--topic", topic,
            label=label,
            timeout=60,
        )

    @staticmethod
    def parse_topic_partitions(output: str) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        pattern = re.compile(
            r"Partition:\s*(\d+).*?Leader:\s*(-?\d+).*?Replicas:\s*([0-9,]+).*?Isr:\s*([0-9,]*)"
        )
        for line in output.splitlines():
            match = pattern.search(line)
            if match:
                rows.append(
                    {
                        "partition": int(match.group(1)),
                        "leader": int(match.group(2)),
                        "replicas": [x for x in match.group(3).split(",") if x],
                        "isr": [x for x in match.group(4).split(",") if x],
                    }
                )
        return rows

    def topic_end_offsets(self, topic: str, label: str) -> tuple[int, str]:
        shell = (
            'if [ -x /opt/kafka/bin/kafka-get-offsets.sh ]; then '
            '/opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka-bootstrap:9092 '
            '--topic "$1" --time -1; '
            'else /opt/kafka/bin/kafka-run-class.sh kafka.tools.GetOffsetShell '
            '--broker-list kafka-bootstrap:9092 --topic "$1" --time -1; fi'
        )
        output = self.k_ns(
            "exec", "kafka-0", "--", "sh", "-c", shell, "sh", topic,
            label=label,
            timeout=60,
        )
        offsets: list[int] = []
        for line in output.splitlines():
            parts = line.strip().split(":")
            if len(parts) >= 3:
                try:
                    offsets.append(int(parts[-1]))
                except ValueError:
                    pass
        if not offsets:
            raise TestFailure(f"Could not parse end offsets for {topic}: {output!r}")
        return sum(offsets), output

    def start_port_forward(self) -> None:
        self.progress(f"Starting Producer port-forward on {self.base_url}.")
        self._port_forward_handle = self.port_forward_log.open("w", encoding="utf-8")
        command = [
            "minikube", "kubectl", "--", "-n", NAMESPACE,
            "port-forward", "svc/producer", f"{self.port}:8000",
        ]
        self.port_forward = subprocess.Popen(
            command,
            cwd=ROOT,
            stdout=self._port_forward_handle,
            stderr=subprocess.STDOUT,
            text=True,
        )
        deadline = time.time() + 90
        last_error = "Producer port-forward is starting"
        while time.time() < deadline:
            if self.port_forward.poll() is not None:
                raise TestFailure(
                    f"Producer port-forward exited early. See {self.port_forward_log}"
                )
            try:
                with urllib.request.urlopen(self.base_url + "/ready", timeout=3) as response:
                    body = response.read().decode("utf-8", errors="replace")
                    if response.status == 200 and '"ready"' in body:
                        self._record("producer-readiness", "GET /ready", body)
                        self.progress(f"Producer API READY at {self.base_url}; port-forward log: {self.port_forward_log}")
                        return
            except Exception as exc:  # transient while port-forward starts
                last_error = str(exc)
            time.sleep(2)
        raise TestFailure(f"Producer did not become ready through port-forward: {last_error}")

    def stop_port_forward(self) -> None:
        if self.port_forward is not None and self.port_forward.poll() is None:
            if os.name == "nt":
                subprocess.run(
                    ["taskkill", "/PID", str(self.port_forward.pid), "/T", "/F"],
                    capture_output=True,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                )
            else:
                self.port_forward.terminate()
            try:
                self.port_forward.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.port_forward.kill()
        if self._port_forward_handle is not None:
            self._port_forward_handle.close()
            self._port_forward_handle = None
        if self.port_forward_log.exists():
            self.show_output("PRODUCER PORT-FORWARD", self.port_forward_log.read_text(encoding="utf-8", errors="replace"), max_lines=12)

    def post_event(self, payload: dict[str, Any]) -> dict[str, Any]:
        data = json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(
            self.base_url + "/events",
            data=data,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(request, timeout=45) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise TestFailure(f"Producer API returned HTTP {exc.code}: {detail}") from exc

    def run_load(self, count: int, interval: float, label: str, timeout: int = 300) -> str:
        proc, log_path, reader = self._start_live_load(count, interval, label)
        try:
            exit_code = self._wait_live_load(proc, reader, timeout, label)
        except Exception:
            if proc.poll() is None:
                proc.terminate()
            raise
        output = log_path.read_text(encoding="utf-8", errors="replace")
        if exit_code != 0:
            raise TestFailure(f"Load generator failed (exit={exit_code}). See {log_path}\n{output[-2000:]}")
        match = re.search(
            r"LOAD_FINISHED\s+acknowledged=(\d+)\s+failed=(\d+)\s+requested=(\d+)",
            output,
        )
        if not match:
            raise TestFailure(f"LOAD_FINISHED summary missing. See {log_path}\n{output[-2000:]}")
        acknowledged, failed, requested = map(int, match.groups())
        if acknowledged != count or failed != 0 or requested != count:
            raise TestFailure(
                f"Load result mismatch: acknowledged={acknowledged}, failed={failed}, "
                f"requested={requested}; expected {count} ACKs and 0 failures. See {log_path}"
            )
        self.progress(f"LOAD VERIFIED: acknowledged={acknowledged}, failed={failed}, requested={requested}.")
        return output

    def wait_db_delta(
        self, before: tuple[int, int], delta: int, timeout: int = 300
    ) -> tuple[int, int]:
        deadline = time.time() + timeout
        last = before
        last_notice = 0.0
        while time.time() < deadline:
            last = self.db_counts("database-counts-poll")
            if last[0] >= before[0] + delta and last[1] >= before[1] + delta:
                self.progress(f"DATABASE CAUGHT UP: analytics={last[0]}, fraud={last[1]}.")
                return last
            if time.time() - last_notice >= 15:
                self.progress(f"Waiting for PostgreSQL persistence: analytics={last[0]}, fraud={last[1]}.")
                last_notice = time.time()
            time.sleep(3)
        raise TestFailure(
            f"Database did not persist {delta} new events in both consumers. "
            f"Before={before}, after={last}"
        )

    def wait_event_rows(self, event_id: str, expected: int = 1, timeout: int = 120) -> None:
        deadline = time.time() + timeout
        last = (-1, -1)
        while time.time() < deadline:
            last = (
                self.db_event_count("analytics_events", event_id, "replay-analytics-count-poll"),
                self.db_event_count("fraud_events", event_id, "replay-fraud-count-poll"),
            )
            if last == (expected, expected):
                return
            time.sleep(2)
        raise TestFailure(f"Event {event_id} row counts are {last}; expected {(expected, expected)}")

    def wait_dlq_delta(self, baseline: int, minimum_delta: int, timeout: int = 120) -> tuple[int, str]:
        deadline = time.time() + timeout
        last_total = baseline
        last_output = ""
        while time.time() < deadline:
            last_total, last_output = self.topic_end_offsets(DLQ_TOPIC, "dlq-offsets-poll")
            if last_total >= baseline + minimum_delta:
                return last_total, last_output
            time.sleep(3)
        raise TestFailure(
            f"DLQ end offsets did not increase by {minimum_delta}; baseline={baseline}, "
            f"current={last_total}; output={last_output}"
        )

    @staticmethod
    def _consumer_ids(rows: list[dict[str, Any]]) -> set[str]:
        return {r["consumer_id"] for r in rows}

    def print_stage(self, title: str, expected: str) -> None:
        self.stage_counter += 1
        print("\n" + "#" * 88)
        print(f"STAGE {self.stage_counter}/{self.total_stages}")
        print(f"TEST: {title}")
        print(f"EXPECTED RESULT: {expected}")
        print(f"STARTED AT: {datetime.now().astimezone().isoformat(timespec='seconds')}")
        print("#" * 88)
        self.progress(f"Test started: {title}")

    def stage(self, title: str, expected: str, fn) -> None:
        self.print_stage(title, expected)
        slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")
        stage_label = f"{self.stage_counter:02d}-{slug}"
        self.start_live_log_watchers(stage_label)
        try:
            details = fn() or "All assertions passed."
            self.stop_live_log_watchers()
            self.results.append((title, "PASS", str(details)))
            print(f"\n[PASS] {title}")
            print(f"RESULT: {details}")
            self.progress("Assertions passed. Capturing Kubernetes, Kafka, Consumer and PostgreSQL evidence.")
            self.capture_snapshot(stage_label, include_logs=True, include_broker_logs=("BONUS" in title))
        except TestSkipped as exc:
            self.stop_live_log_watchers()
            self.skip(title, str(exc))
        except Exception as exc:
            self.stop_live_log_watchers()
            message = str(exc)
            print(f"\n[FAIL] {title}")
            print(f"REASON: {message}")
            self.results.append((title, "FAIL", message))
            with (self.evidence_dir / "failure-details.txt").open("a", encoding="utf-8") as handle:
                handle.write(f"\n[{title}]\n{message}\n")
            self.progress("Test failed. Capturing diagnostic evidence before continuing.")
            try:
                self.capture_snapshot(stage_label + "-FAILED", include_logs=True, include_broker_logs=("BONUS" in title))
            except Exception as evidence_exc:
                print(f"[WARN] Diagnostic snapshot had an issue: {evidence_exc}")

    def skip(self, title: str, reason: str) -> None:
        print(f"[SKIP] {title}: {reason}")
        self.results.append((title, "SKIP", reason))

    @staticmethod
    def confirm(prompt: str) -> bool:
        answer = input(f"\n{prompt}\nType YES to continue (anything else skips): ").strip()
        return answer.upper() == "YES"

    def preflight(self) -> None:
        print("\nPRE-FLIGHT CHECKS")
        if sys.version_info < (3, 11):
            raise TestFailure(f"Python 3.11+ is required; current version is {sys.version.split()[0]}")
        self.progress("Checking Minikube host, kubelet and Kubernetes API Server.")
        status = self.run_cmd(["minikube", "status"], label="minikube-status", timeout=60, show=True)
        for component in ("host", "kubelet", "apiserver"):
            if not re.search(rf"{component}:\s+Running", status, re.IGNORECASE):
                raise TestFailure(f"Minikube {component} is not Running.\n{status}")

        expected = {
            "app=kafka": 3,
            "app=postgres": 1,
            "app=producer": 1,
            "app=analytics-consumer": 2,
            "app=fraud-consumer": 2,
        }
        for selector, count in expected.items():
            pods = self.wait_pods(selector, count, timeout=180)
            print(f"[OK] {selector}: {len(pods)} Ready Pod(s)")

        db_check = self.k_ns(
            "exec", "deployment/producer", "--", "python", "-m", "app.admin", "verify",
            label="preflight-database-verify",
            timeout=60,
        )
        if "DATABASE VERIFICATION" not in db_check:
            raise TestFailure(f"Producer cannot verify PostgreSQL.\n{db_check}")

        db_host = self.k_ns(
            "exec", "deployment/producer", "--", "python", "-c",
            "import os; from urllib.parse import urlparse; print(urlparse(os.environ['DATABASE_URL']).hostname)",
            label="preflight-database-host",
            timeout=60,
        ).strip().splitlines()[-1]
        if db_host != "postgres":
            raise TestFailure(
                f"Producer DATABASE_URL host is {db_host!r}, expected 'postgres'. "
                "Apply the updated k8s\\applications.yaml so the producer imports banking-a4-secret."
            )

        topic = self.topic_description(TOPIC, "preflight-main-topic")
        partitions = self.parse_topic_partitions(topic)
        if len(partitions) != 3 or any(len(p["replicas"]) != 3 or len(p["isr"]) != 3 for p in partitions):
            raise TestFailure(f"Main topic must have 3 partitions, RF=3 and ISR=3 before tests.\n{topic}")
        if "min.insync.replicas=2" not in topic:
            raise TestFailure(f"Main topic does not advertise min.insync.replicas=2.\n{topic}")
        dlq = self.topic_description(DLQ_TOPIC, "preflight-dlq-topic")
        dlq_partitions = self.parse_topic_partitions(dlq)
        if len(dlq_partitions) != 3 or any(len(p["replicas"]) != 3 or len(p["isr"]) != 3 for p in dlq_partitions):
            raise TestFailure(f"DLQ topic must have 3 partitions, RF=3 and ISR=3 before tests.\n{dlq}")
        pvc_output = self.k_ns("get", "pvc", label="preflight-persistent-volume-claims")
        bound_claims = re.findall(r"^([^\s]+)\s+Bound\s+", pvc_output, re.MULTILINE)
        if len(bound_claims) < 4:
            raise TestFailure(f"Expected 3 Kafka PVCs and 1 PostgreSQL PVC to be Bound.\n{pvc_output}")

        for group in GROUPS:
            self.wait_group_members(group, 2, timeout=120)
            self.wait_group_lag_zero(group, timeout=180)

        self.start_port_forward()
        print("[PASS] Pre-flight: cluster, workloads, PostgreSQL, Kafka topics and Producer API are ready.")
        self.capture_snapshot("00-preflight", include_logs=False)

    def test_01_parallel_processing(self) -> str:
        self.progress("Recording PostgreSQL baseline counts before the parallel workload.")
        before = self.db_counts("01-db-counts-before")
        self.progress(f"Baseline DB counts: analytics={before[0]}, fraud={before[1]}.")
        load_output = self.run_load(180, 0.02, "01-parallel-load", timeout=240)
        self.progress("Checking Kafka Consumer Group membership, all 3 partitions and LAG=0.")
        for group in GROUPS:
            output, rows = self.wait_group_lag_zero(group, timeout=300)
            self._record(f"01-{group}-final", "consumer-groups --describe", output)
            members = self._consumer_ids(rows)
            if len(members) < 2 or {r["partition"] for r in rows} != {0, 1, 2}:
                raise TestFailure(f"{group} did not assign all 3 partitions across at least 2 members: {rows}")

        after = self.wait_db_delta(before, 180, timeout=300)
        self.progress(f"PostgreSQL rows verified: {before} -> {after}. Fetching Analytics and Fraud logs.")
        analytics_logs = self.k_ns(
            "logs", "-l", "app=analytics-consumer", "--prefix", "--since=30m", "--tail=1500",
            label="01-analytics-logs",
        )
        fraud_logs = self.k_ns(
            "logs", "-l", "app=fraud-consumer", "--prefix", "--since=30m", "--tail=1500",
            label="01-fraud-logs",
        )
        log_evidence: list[str] = []
        for role, logs in (("analytics", analytics_logs), ("fraud", fraud_logs)):
            processed_pods = set(
                re.findall(r"\[pod/([^/]+)/[^]]+\].*?PROCESSED", logs)
            )
            if len(processed_pods) < 2:
                raise TestFailure(
                    f"Only {len(processed_pods)} {role} Pod(s) show PROCESSED records "
                    f"({sorted(processed_pods)}); expected both replicas."
                )

            # Kafka group snapshots are authoritative for assignment and commits:
            # all three partitions are assigned and LAG=0. App log markers are
            # supplementary because a bounded --since/--tail window may omit
            # assignment events emitted during an earlier startup/rebalance.
            commit_marker = "OFFSET_COMMITTED" in logs
            assignment_marker = "PARTITION_ASSIGNMENT" in logs
            log_evidence.append(
                f"{role}: processed_pods={len(processed_pods)}, "
                f"OFFSET_COMMITTED_log={'yes' if commit_marker else 'not in captured window'}, "
                f"PARTITION_ASSIGNMENT_log={'yes' if assignment_marker else 'not in captured window'}"
            )

        self._record("01-load-summary", "scripts/load.py --count 180", load_output[-3000:])
        return (
            f"180/180 events acknowledged; both consumer groups assigned all 3 partitions "
            f"across 2 members with LAG=0; both replicas in each group logged PROCESSED; "
            f"DB counts changed {before} -> {after}. Log-marker visibility: "
            + "; ".join(log_evidence)
            + "."
        )

    def test_02_consumer_failure(self) -> str:
        before = self.db_counts("02-db-counts-before")
        before_output, before_rows = self.wait_group_members("analytics-group", 2, timeout=90)
        self._record("02-group-before", "analytics-group before Pod failure", before_output)
        old_ids = self._consumer_ids(before_rows)
        old_pods = self.ready_pods("app=analytics-consumer")
        old_names = {p["metadata"]["name"] for p in old_pods}
        if len(old_names) != 2:
            raise TestFailure(f"Expected 2 Analytics Pods before failure, found {old_names}")
        victim = sorted(old_names)[0]
        survivor = sorted(old_names - {victim})[0]

        # Keep a sustained workload running while force-deleting one Consumer Pod.
        self.progress(f"Starting 300-event workload; target Pod for failure injection: {victim}.")
        proc, load_path, load_reader = self._start_live_load(300, 0.08, "02-failure-load")
        try:
            time.sleep(2)
            self.progress(f"FAULT INJECTION: force-deleting Analytics Pod {victim} while producer load is active.")
            delete_output = self.k_ns(
                "delete", "pod", victim, "--grace-period=0", "--force",
                label="02-force-delete-analytics-pod",
                timeout=60,
                show=True,
            )
            self._record("02-pod-failure-action", "delete one Analytics Pod during load", delete_output)

            self.progress("Waiting for the Kubernetes Deployment controller to create a replacement Pod.")
            deadline = time.time() + 180
            recovered_pods: list[dict[str, Any]] = []
            last_notice = 0.0
            while time.time() < deadline:
                recovered_pods = self.ready_pods("app=analytics-consumer")
                recovered_names = {p["metadata"]["name"] for p in recovered_pods}
                if len(recovered_names) == 2 and survivor in recovered_names and recovered_names != old_names:
                    break
                if time.time() - last_notice >= 12:
                    self.progress(f"Replacement status: {len(recovered_names)}/2 Analytics Pods Ready.")
                    last_notice = time.time()
                time.sleep(3)
            else:
                raise TestFailure(
                    f"Deployment did not replace deleted Pod. before={old_names}, "
                    f"after={{{', '.join(sorted(p['metadata']['name'] for p in recovered_pods))}}}"
                )
            pods_after = self.k_ns(
                "get", "pods", "-l", "app=analytics-consumer", "-o", "wide",
                label="02-analytics-pods-after-replacement",
            )
            self._record("02-pods-after-replacement", "Analytics Pods after failure recovery", pods_after)
            self.show_output("ANALYTICS PODS AFTER REPLACEMENT", pods_after, max_lines=25)

            self.progress("Checking that the replacement Consumer ID joined analytics-group and rebalancing completed.")
            rebalance_deadline = time.time() + 180
            after_output = ""
            after_rows: list[dict[str, Any]] = []
            new_ids: set[str] = set()
            while time.time() < rebalance_deadline:
                after_output = self.group_output("analytics-group", record=False)
                after_rows = self.parse_group(after_output)
                new_ids = self._consumer_ids(after_rows)
                partitions = {r["partition"] for r in after_rows}
                if len(new_ids) == 2 and partitions == {0, 1, 2} and new_ids != old_ids:
                    break
                time.sleep(3)
            else:
                raise TestFailure(
                    f"Consumer group did not rebalance to the replacement member. "
                    f"before={old_ids}, after={new_ids}, rows={after_rows}, output={after_output[-1500:]}"
                )
            self._record("02-group-after-rebalance", "analytics-group after Pod replacement", after_output)
            self.show_output("ANALYTICS GROUP AFTER REBALANCING", after_output, max_lines=25)

            exit_code = self._wait_live_load(proc, load_reader, 300, "Consumer failure")
            output = load_path.read_text(encoding="utf-8", errors="replace")
            if exit_code != 0 or not re.search(
                r"LOAD_FINISHED\s+acknowledged=300\s+failed=0\s+requested=300", output
            ):
                raise TestFailure(f"Load was not fully acknowledged during Pod failure.\n{output[-2000:]}")

            # Send a short second batch after the replacement has joined, so the new Pod
            # must demonstrate actual message processing rather than only registration.
            recovery_load = self.run_load(60, 0.05, "02-recovery-load", timeout=180)
            self._record("02-recovery-load-summary", "60-event load after replacement", recovery_load[-2500:])

            _, final_rows = self.wait_group_lag_zero("analytics-group", timeout=360)
            if len(self._consumer_ids(final_rows)) != 2:
                raise TestFailure(f"Analytics group did not return to two members: {final_rows}")
            after = self.wait_db_delta(before, 360, timeout=360)
            fraud_group_output, fraud_group_rows = self.wait_group_lag_zero("fraud-group", timeout=240)
            self._record("02-fraud-group-after-load", "fraud-group after consumer failure workload", fraud_group_output)
            if not fraud_group_rows or any(r["lag"] != 0 for r in fraud_group_rows):
                raise TestFailure(f"Fraud consumer group did not catch up during the failure experiment: {fraud_group_rows}")
            survivor_logs = self.k_ns(
                "logs", survivor, "--since=20m", "--tail=1500",
                label="02-surviving-consumer-logs",
            )
            replacement_name = sorted({p["metadata"]["name"] for p in recovered_pods} - old_names)[0]
            replacement_logs = self.k_ns(
                "logs", replacement_name, "--since=20m", "--tail=1500",
                label="02-replacement-consumer-logs",
            )
            if "PROCESSED" not in survivor_logs or "OFFSET_COMMITTED" not in survivor_logs:
                raise TestFailure("Surviving consumer logs do not prove continued processing and offset commits.")
            if "PARTITION_ASSIGNMENT" not in replacement_logs or "PROCESSED" not in replacement_logs:
                raise TestFailure("Replacement consumer did not join the group and process events.")
            events = self.k_ns(
                "get", "events", "--sort-by=.lastTimestamp",
                label="02-kubernetes-events-after-failure",
            )
            self._record("02-kubernetes-events", "Kubernetes events after consumer failure", events)
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
            load_reader.join(timeout=10)

        return (
            f"300/300 events acknowledged during Pod {victim} failure plus 60/60 after recovery; "
            f"Deployment created a replacement; surviving Pod {survivor} continued processing; "
            f"replacement joined and processed the recovery batch; Consumer IDs changed; "
            f"DB counts {before} -> {after}; Analytics LAG=0."
        )

    def test_03_replay_deduplication(self) -> str:
        self.progress("Creating one unique event_id that will intentionally be published twice.")
        event_id = f"auto-replay-{self.run_id}-{uuid.uuid4().hex[:8]}"
        payload = {
            "event_id": event_id,
            "account_id": f"ACC-REPLAY-{self.run_id[-6:]}",
            "event_type": "DEPOSIT",
            "amount": "2500.00",
            "currency": "IRR",
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
            "metadata": {"scenario": "automated-same-event-sent-twice"},
        }
        first = self.post_event(payload)
        second = self.post_event(payload)
        if first.get("event_id") != second.get("event_id") or first.get("offset") == second.get("offset"):
            raise TestFailure(f"Expected same event_id at two different Kafka offsets: {first}, {second}")
        if first.get("partition") != second.get("partition"):
            raise TestFailure(f"Same account key was sent to different partitions: {first}, {second}")

        self.wait_event_rows(event_id, expected=1, timeout=180)
        analytics_logs = self.k_ns(
            "logs", "-l", "app=analytics-consumer", "--prefix", "--since=10m", "--tail=2000",
            label="03-analytics-replay-logs",
        )
        fraud_logs = self.k_ns(
            "logs", "-l", "app=fraud-consumer", "--prefix", "--since=10m", "--tail=2000",
            label="03-fraud-replay-logs",
        )
        for role, logs in (("analytics", analytics_logs), ("fraud", fraud_logs)):
            if event_id not in logs or "duplicate_skipped" not in logs:
                raise TestFailure(f"{role} logs do not show duplicate_skipped for {event_id}.")
        a_count = self.db_event_count("analytics_events", event_id, "03-analytics-event-count")
        f_count = self.db_event_count("fraud_events", event_id, "03-fraud-event-count")
        if (a_count, f_count) != (1, 1):
            raise TestFailure(f"Duplicate event produced unexpected DB rows: analytics={a_count}, fraud={f_count}")
        self._record("03-replay-acks", "POST same event twice", json.dumps({"first": first, "second": second}, indent=2))
        return (
            f"The same event_id was published twice to Kafka at offsets {first['offset']} and {second['offset']}; "
            "both consumer databases contain exactly one row and both logs show duplicate_skipped."
        )

    def test_04_partition_ordering(self) -> str:
        self.progress("Producing five ordered events for each of two independent account keys.")
        prefix = f"auto-order-{self.run_id}-{uuid.uuid4().hex[:6]}-"
        accounts = ("ACC-AUTO-ORDER-A", "ACC-AUTO-ORDER-B")
        sent: dict[str, list[dict[str, Any]]] = {account: [] for account in accounts}
        for sequence in range(1, 6):
            for account in accounts:
                suffix = "A" if account.endswith("A") else "B"
                payload = {
                    "event_id": f"{prefix}{suffix}-{sequence:02d}",
                    "account_id": account,
                    "event_type": "DEPOSIT" if sequence % 2 else "WITHDRAWAL",
                    "amount": str(100 * sequence),
                    "currency": "IRR",
                    "event_timestamp": datetime.now(timezone.utc).isoformat(),
                    "metadata": {"sequence_for_account": sequence, "test_run": self.run_id},
                }
                sent[account].append(self.post_event(payload))

        for account, results in sent.items():
            partitions = {int(r["partition"]) for r in results}
            offsets = [int(r["offset"]) for r in results]
            if len(partitions) != 1:
                raise TestFailure(f"Account {account} was spread across partitions: {partitions}")
            if offsets != sorted(offsets) or len(set(offsets)) != 5:
                raise TestFailure(f"Offsets are not strictly increasing for {account}: {offsets}")

        self.progress("Producer ACKs collected. Checking one-partition-per-account and increasing offsets.")
        deadline = time.time() + 180
        rows: list[tuple[str, str, int, int]] = []
        while time.time() < deadline:
            rows = self.db_order_rows(prefix)
            if len(rows) == 10:
                break
            time.sleep(2)
        if len(rows) != 10:
            raise TestFailure(f"Expected 10 ordered records in analytics_events, found {len(rows)}")

        for account in accounts:
            account_rows = [r for r in rows if r[0] == account]
            partitions = {r[2] for r in account_rows}
            offsets = [r[3] for r in account_rows]
            if len(account_rows) != 5 or len(partitions) != 1 or offsets != sorted(offsets):
                raise TestFailure(f"PostgreSQL ordering evidence is invalid for {account}: {account_rows}")
        ordering_output = "\n".join(map(str, rows))
        self._record("04-order-db-rows", "PostgreSQL account ordering query", ordering_output)
        self.show_output("PER-ACCOUNT PARTITION / OFFSET ORDERING", ordering_output, max_lines=25)
        for group in GROUPS:
            group_output, _group_rows = self.wait_group_lag_zero(group, timeout=180)
            self._record(f"04-{group}-caught-up", "consumer group after ordering test", group_output)
        return (
            "10 events (5 per account) were persisted; each account stayed on one Kafka partition and "
            "its offsets increased in publication order. No cross-account ordering is claimed."
        )

    def test_05_invalid_event_dlq(self) -> str:
        self.progress("Recording database and DLQ baselines before publishing malformed JSON.")
        before_counts = self.db_counts("05-db-counts-before-invalid")
        before_dlq, before_offsets = self.topic_end_offsets(DLQ_TOPIC, "05-dlq-offsets-before")
        self._record("05-dlq-before-summary", "DLQ offsets before invalid event", before_offsets)
        self.progress("FAULT INJECTION: publishing one malformed event to the main financial-events topic.")
        invalid_output = self.k_ns(
            "exec", "deployment/producer", "--", "python", "-m", "app.admin", "send-invalid",
            label="05-send-invalid-event",
            timeout=90,
        )
        self.show_output("INVALID EVENT PUBLISHER", invalid_output, max_lines=20)
        if "Invalid payload published" not in invalid_output:
            raise TestFailure(f"Invalid event publisher did not confirm Kafka publish.\n{invalid_output}")

        self.progress("Waiting for both independent consumer groups to route the malformed event into DLQ.")
        after_dlq, after_offsets = self.wait_dlq_delta(before_dlq, 2, timeout=180)
        self._record("05-dlq-offsets-after", "DLQ offsets after invalid event", after_offsets)
        analytics_logs = self.k_ns(
            "logs", "-l", "app=analytics-consumer", "--prefix", "--since=10m", "--tail=2000",
            label="05-analytics-dlq-logs",
        )
        fraud_logs = self.k_ns(
            "logs", "-l", "app=fraud-consumer", "--prefix", "--since=10m", "--tail=2000",
            label="05-fraud-dlq-logs",
        )
        if "SENT_TO_DLQ" not in analytics_logs or "SENT_TO_DLQ" not in fraud_logs:
            raise TestFailure("Both independent consumer groups must log SENT_TO_DLQ for the invalid event.")
        self.progress("Inspecting the actual DLQ payload envelope (source_topic, raw_value, error_type).")
        dlq_inspection = self.k_ns(
            "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server", "kafka-bootstrap:9092", "--topic", DLQ_TOPIC,
            "--from-beginning", "--max-messages", "5000", "--timeout-ms", "10000",
            label="05-inspect-dlq-payloads",
            timeout=30,
        )
        self.show_output("DLQ MESSAGE PAYLOADS", dlq_inspection, max_lines=30)
        if "source_topic" not in dlq_inspection or "raw_value" not in dlq_inspection or "error_type" not in dlq_inspection:
            raise TestFailure(f"DLQ payload inspection did not show the failure envelope.\n{dlq_inspection[-2000:]}")
        for group in GROUPS:
            output, rows = self.wait_group_lag_zero(group, timeout=180)
            self._record(f"05-{group}-after-invalid", "consumer group after DLQ", output)
        after_counts = self.db_counts("05-db-counts-after-invalid")
        if after_counts != before_counts:
            raise TestFailure(
                f"Invalid event unexpectedly changed business tables: before={before_counts}, after={after_counts}"
            )
        return (
            f"Malformed event was isolated; DLQ end offsets increased by {after_dlq - before_dlq} "
            "(expected at least 2, one per consumer group); both groups logged SENT_TO_DLQ and reached LAG=0; "
            "DLQ payloads were inspected and contain source_topic/raw_value/error_type; "
            "business table counts remained unchanged."
        )

    def test_06_offset_restart(self) -> str:
        if not self.confirm(
            "OFFSET RESTART WARNING: Analytics offsets will be reset to the earliest retained message. "
            "The test replays the topic, but PostgreSQL rows should remain unchanged due to event_id deduplication."
        ):
            raise TestSkipped("User declined the offset reset.")

        self.progress("Recording PostgreSQL counts before replay; these counts must remain unchanged.")
        before_counts = self.db_counts("06-db-counts-before-reset")
        reset_output = ""
        try:
            self.progress("Stopping Analytics Consumers temporarily so the group has no active members.")
            self.k_ns("scale", "deployment/analytics-consumer", "--replicas=0", label="06-stop-analytics-consumers", show=True)
            self.wait_pods("app=analytics-consumer", 0, timeout=90)
            # Allow Kafka's group coordinator to expire the stopped members before reset-offsets.
            time.sleep(12)
            self.progress("RESETTING analytics-group offsets to earliest retained messages (user confirmed YES).")
            reset_output = self.k_ns(
                "exec", "kafka-0", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
                "--bootstrap-server", "kafka-bootstrap:9092", "--group", "analytics-group",
                "--topic", TOPIC, "--reset-offsets", "--to-earliest", "--execute",
                label="06-reset-analytics-offsets-to-earliest",
                timeout=90,
                show=True,
            )
        finally:
            # Restore two replicas even if offset reset fails.
            self.progress("Restoring Analytics Deployment to two replicas after offset reset.")
            self.k_ns("scale", "deployment/analytics-consumer", "--replicas=2", label="06-restart-analytics-consumers", show=True)
        self.wait_pods("app=analytics-consumer", 2, timeout=180)
        self.k_ns(
            "rollout", "status", "deployment/analytics-consumer", "--timeout=180s",
            label="06-analytics-rollout-after-reset", timeout=200,
        )
        self.progress("Waiting for Analytics Consumers to replay retained messages and return to LAG=0.")
        output, rows = self.wait_group_lag_zero("analytics-group", timeout=420)
        if len(self._consumer_ids(rows)) != 2:
            raise TestFailure(f"Analytics group did not return to two members after offset replay: {rows}")
        self._record("06-analytics-group-after-replay", "analytics-group after earliest replay", output)
        after_counts = self.db_counts("06-db-counts-after-replay")
        if after_counts != before_counts:
            raise TestFailure(
                f"Database rows changed after replay; deduplication failed. before={before_counts}, after={after_counts}"
            )
        logs = self.k_ns(
            "logs", "-l", "app=analytics-consumer", "--prefix", "--since=20m", "--tail=2500",
            label="06-analytics-replay-logs",
        )
        if "duplicate_skipped" not in logs:
            raise TestFailure("Analytics logs did not show duplicate_skipped during offset replay.")
        self._record("06-reset-command-output", "reset-offsets --to-earliest --execute", reset_output)
        return (
            f"Analytics group replayed the retained topic from earliest and returned to LAG=0 across {len(rows)} "
            f"partition rows; PostgreSQL counts remained {before_counts}; duplicate_skipped was observed."
        )

    def test_bonus_broker_failure(self) -> str:
        if not self.confirm(
            "BONUS WARNING: Kafka StatefulSet will temporarily scale from 3 brokers to 2, then return to 3. "
            "Do not close this window. The script always attempts to restore 3 brokers."
        ):
            raise TestSkipped("User declined broker failure test.")

        before_counts = self.db_counts("bonus-db-counts-before")
        before_total, before_offsets = self.topic_end_offsets(TOPIC, "bonus-main-topic-offsets-before")
        before_desc = self.topic_description(TOPIC, "bonus-topic-before-failure")
        before_parts = self.parse_topic_partitions(before_desc)
        if len(before_parts) != 3 or any(len(p["isr"]) != 3 for p in before_parts):
            raise TestFailure(f"Bonus test requires all 3 replicas in ISR before failure.\n{before_desc}")

        proc: subprocess.Popen[str] | None = None
        load_reader = None
        load_path = self.live_dir / "bonus-broker-load.log"
        down_attempted = False
        load_output = ""
        during_desc = ""
        after_desc = ""
        try:
            self.progress("Starting a live 180-event workload before broker failure injection.")
            proc, load_path, load_reader = self._start_live_load(180, 0.08, "bonus-broker-load")
            time.sleep(2)
            down_attempted = True
            self.progress("FAULT INJECTION: scaling Kafka StatefulSet from 3 brokers to 2.")
            self.k_ns(
                "scale", "statefulset/kafka", "--replicas=2",
                label="bonus-scale-kafka-to-two", show=True,
            )
            self.wait_pods("app=kafka", 2, timeout=180)
            self.progress("Verifying partition leaders and ISR=2 on the two surviving brokers.")
            deadline = time.time() + 120
            last_parts: list[dict[str, Any]] = []
            last_notice = 0.0
            while time.time() < deadline:
                during_desc = self.topic_description(TOPIC, "bonus-topic-during-failure-poll")
                last_parts = self.parse_topic_partitions(during_desc)
                if len(last_parts) == 3 and all(
                    p["leader"] in {1, 2} and len(p["isr"]) == 2 and set(p["isr"]).issubset({"1", "2"})
                    for p in last_parts
                ):
                    break
                if time.time() - last_notice >= 12:
                    self.progress(f"Broker-failure ISR observation: {last_parts}")
                    last_notice = time.time()
                time.sleep(4)
            else:
                raise TestFailure(f"Topic did not retain leader and ISR>=2 during broker failure: {last_parts}")
            self._record("bonus-topic-during-failure", "Topic description with 2 brokers", during_desc)
            self.show_output("KAFKA TOPIC DURING BROKER FAILURE (ISR SHOULD BE 2)", during_desc, max_lines=30)

            exit_code = self._wait_live_load(proc, load_reader, 300, "Broker failure")
            load_output = load_path.read_text(encoding="utf-8", errors="replace")
            if exit_code != 0 or not re.search(
                r"LOAD_FINISHED\s+acknowledged=180\s+failed=0\s+requested=180", load_output
            ):
                raise TestFailure(f"Not all events were acknowledged during broker failure.\n{load_output[-2500:]}")

            for group in GROUPS:
                output, _rows = self.wait_group_lag_zero(group, timeout=420)
                self._record(f"bonus-{group}-after-load", "consumer group after broker failure load", output)
            after_counts = self.wait_db_delta(before_counts, 180, timeout=420)
            after_total, after_offsets = self.topic_end_offsets(TOPIC, "bonus-main-topic-offsets-after-load")
            if after_total - before_total < 180:
                raise TestFailure(
                    f"Kafka end offsets advanced by {after_total - before_total}, expected at least 180 acknowledged events."
                )
            self._record("bonus-main-topic-offsets-after-load", "main topic offsets after load", after_offsets)
        finally:
            if proc is not None and proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    proc.kill()
            # Recovery is unconditional: never leave the cluster intentionally at 2 brokers.
            if down_attempted:
                self.progress("RECOVERY: restoring Kafka StatefulSet to 3 brokers.")
                self.k_ns(
                    "scale", "statefulset/kafka", "--replicas=3",
                    label="bonus-restore-kafka-three", show=True,
                )
                self.k_ns(
                    "rollout", "status", "statefulset/kafka", "--timeout=600s",
                    label="bonus-kafka-rollout-after-recovery", timeout=620,
                )
                self.progress("Kafka StatefulSet rollout completed after broker recovery.")
            if load_reader is not None:
                load_reader.join(timeout=10)

        self.wait_pods("app=kafka", 3, timeout=240)
        after_desc = self.topic_description(TOPIC, "bonus-topic-after-recovery")
        after_parts = self.parse_topic_partitions(after_desc)
        if len(after_parts) != 3 or any(len(p["isr"]) != 3 for p in after_parts):
            raise TestFailure(f"Broker returned but ISR did not recover to 3 for every partition.\n{after_desc}")
        self._record("bonus-topic-after-recovery", "Topic description after broker recovery", after_desc)
        self.show_output("KAFKA TOPIC AFTER BROKER RECOVERY (ISR SHOULD BE 3)", after_desc, max_lines=30)
        return (
            f"One broker was removed while 180 events were produced; 180/180 were acknowledged; "
            "all partitions retained a leader on a surviving broker and ISR contained the two surviving replicas; "
            "end offsets advanced by at least 180; "
            f"broker 3 returned and ISR recovered to 3. DB counts after load={after_counts}."
        )

    def write_summary(self) -> None:
        counts = {status: sum(1 for _, s, _ in self.results if s == status) for status in ("PASS", "FAIL", "SKIP")}
        lines = [
            "Assignment 4 Automated Test Summary",
            f"Run ID: {self.run_id}",
            f"Suite: {self.suite}",
            f"Evidence directory: {self.evidence_dir}",
            "",
        ]
        for title, status, details in self.results:
            lines.append(f"[{status}] {title}")
            lines.append(f"  {details}")
        lines += [
            "",
            f"TOTAL: PASS={counts['PASS']} FAIL={counts['FAIL']} SKIP={counts['SKIP']}",
        ]
        summary = "\n".join(lines) + "\n"
        (self.evidence_dir / "SUMMARY.txt").write_text(summary, encoding="utf-8")
        md = ["# Assignment 4 - Automated Test Summary", "", f"- Run ID: `{self.run_id}`", f"- Suite: `{self.suite}`", "", "| Test | Status | Result |", "|---|---|---|"]
        for title, status, details in self.results:
            md.append(f"| {title} | **{status}** | {details.replace('|', '/')} |")
        md.extend(["", f"**TOTAL: PASS={counts['PASS']} FAIL={counts['FAIL']} SKIP={counts['SKIP']}**", ""])
        (self.evidence_dir / "SUMMARY.md").write_text("\n".join(md), encoding="utf-8")
        csv_rows = ["test,status,result"]
        for title, status, details in self.results:
            csv_rows.append('"' + title.replace('"', '""') + '","' + status + '","' + details.replace('"', '""').replace('\n', ' ') + '"')
        (self.evidence_dir / "RESULTS.csv").write_text("\n".join(csv_rows) + "\n", encoding="utf-8")
        self._summary_written = True
        print("\n" + "=" * 88)
        print("FINAL TEST SUMMARY")
        print(summary)
        print(f"Evidence saved to: {self.evidence_dir}")

    def execute(self) -> int:
        self._install_console_capture()
        try:
            return self._execute_body()
        finally:
            self.stop_live_log_watchers()
            self.stop_port_forward()
            if not self._summary_written:
                self.write_summary()
            self._finalize_evidence()
            self._restore_console_capture()
            print(f"\n[EVIDENCE READY] Folder: {self.evidence_dir}")
            print(f"[EVIDENCE READY] ZIP:    {self.evidence_zip}")

    def _execute_body(self) -> int:
        print("\n" + "#" * 76)
        print("ASSIGNMENT 4 - AUTOMATED KAFKA / KUBERNETES TEST SUITE")
        print(f"Suite: {self.suite.upper()}")
        print("This runner does not delete the namespace, PVCs, or PostgreSQL rows.")
        print("#" * 76)
        try:
            self.preflight()
        except Exception as exc:
            print(f"\n[PRE-FLIGHT FAIL] {exc}")
            self.results.append(("Pre-flight", "FAIL", str(exc)))
            try:
                self.capture_snapshot("00-preflight-FAILED", include_logs=True, include_broker_logs=True)
            except Exception as evidence_exc:
                print(f"[WARN] Preflight evidence capture failed: {evidence_exc}")
            self.write_summary()
            self.stop_port_forward()
            return 1

        try:
            if self.suite in {"core", "all"}:
                if self.only_test in {None, "01"}:
                    self.stage(
                        "01 - Parallel Consumer Processing",
                        "180 events acknowledged; both replicas in each group process records; all 3 partitions are assigned; LAG=0; DB rows increase by 180 in each consumer table.",
                        self.test_01_parallel_processing,
                    )
                if self.only_test in {None, "02"}:
                    self.stage(
                        "02 - Consumer Pod Failure and Rebalancing",
                        "During a 300-event workload one Analytics Pod is force-deleted; Kubernetes replaces it; the surviving member continues processing; a recovery batch is processed by the replacement.",
                        self.test_02_consumer_failure,
                    )
                if self.only_test in {None, "03"}:
                    self.stage(
                        "03 - Repeated Event / Replay / Deduplication",
                        "The same event_id is published twice at different Kafka offsets, while Analytics and Fraud each persist exactly one row.",
                        self.test_03_replay_deduplication,
                    )
                if self.only_test in {None, "04"}:
                    self.stage(
                        "04 - Partition Key and Per-Account Ordering",
                        "Five events for each of two accounts use one partition per account and strictly increasing offsets in publication order.",
                        self.test_04_partition_ordering,
                    )
                if self.only_test in {None, "05"}:
                    self.stage(
                        "05 - Invalid Event and Dead Letter Queue",
                        "A malformed event is isolated in the DLQ by both consumer groups, original offsets are committed, and business tables remain unchanged.",
                        self.test_05_invalid_event_dlq,
                    )
                if self.only_test in {None, "06"}:
                    self.stage(
                        "06 - Offset Restart and Replay Safety",
                        "Analytics offsets reset to earliest; retained events replay; consumer catches up to LAG=0; PostgreSQL row counts do not increase.",
                        self.test_06_offset_restart,
                    )
            if self.suite in {"bonus", "all"} and self.only_test is None:
                self.stage(
                    "BONUS - Kafka Broker Failure and Replica Recovery",
                    "One of three brokers is removed during production; writes continue with ISR>=2; all acknowledged events remain in Kafka; broker returns and ISR recovers to 3.",
                    self.test_bonus_broker_failure,
                )
        finally:
            self.stop_port_forward()
            try:
                self.capture_snapshot("99-final", include_logs=True, include_broker_logs=True)
            except Exception as exc:
                print(f"[WARN] Final evidence snapshot failed: {exc}")
            self.write_summary()

        failures = sum(1 for _, status, _ in self.results if status == "FAIL")
        return 1 if failures else 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Automated Assignment 4 test runner")
    parser.add_argument("--suite", choices=("core", "bonus", "all"), default="core")
    parser.add_argument(
        "--video-mode",
        action="store_true",
        help="Show live progress and collect expanded video/evidence snapshots.",
    )
    parser.add_argument(
        "--test",
        choices=("01", "02", "03", "04", "05", "06"),
        help="Run only one required experiment, e.g. --suite core --test 01.",
    )
    args = parser.parse_args()
    if args.test and args.suite != "core":
        parser.error("--test can only be used with --suite core")
    runner = Assignment4TestRunner(args.suite, only_test=args.test)
    runner.video_mode = args.video_mode
    return runner.execute()


if __name__ == "__main__":
    raise SystemExit(main())
