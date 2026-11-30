"""Cliente do projeto MOM. Inicie sempre por: python main.py"""
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
import json
import multiprocessing
from pathlib import Path
import queue
import threading
import time
import tkinter as tk
from tkinter import filedialog, messagebox, ttk
import uuid

import pika

from config import (
    DASHBOARD_READY_TIMEOUT_SECONDS, EXCHANGE, JOB_TIMEOUT_SECONDS,
    PROCESS_TERMINATE_TIMEOUT_SECONDS, WORKERS, connection, declare_exchange,
    declare_task_queue, queue_name, routing_key,
)
from counter import normalize_keywords
from dashboard import Dashboard
from producer import PublishCancelled, read_and_publish
from worker import run_worker


def prepare_job(job_id: str):
    conn = connection()
    try:
        ch = conn.channel()
        declare_exchange(ch)
        declare_task_queue(ch, job_id)
    finally:
        if conn.is_open:
            conn.close()


def send_stops(job_id: str, how_many: int):
    conn = connection()
    try:
        ch = conn.channel()
        ch.confirm_delivery()
        for _ in range(how_many):
            ch.basic_publish(
                exchange="", routing_key=queue_name(job_id),
                body=json.dumps({"kind": "stop"}).encode("utf-8"),
                properties=pika.BasicProperties(delivery_mode=pika.DeliveryMode.Persistent),
                mandatory=True,
            )
    finally:
        if conn.is_open:
            conn.close()


def publish_finished(job_id: str, expected: int):
    conn = connection()
    try:
        ch = conn.channel()
        declare_exchange(ch)
        ch.confirm_delivery()
        ch.basic_publish(
            exchange=EXCHANGE,
            routing_key=routing_key(job_id, "concluido"),
            body=json.dumps({"kind": "finish", "expected_lines": expected}).encode("utf-8"),
        )
    finally:
        if conn.is_open:
            conn.close()


def delete_task_queue(job_id: str):
    """Remove a fila do job; deve ser chamada somente apos encerrar os workers."""
    conn = connection()
    try:
        conn.channel().queue_delete(queue=queue_name(job_id))
    finally:
        if conn.is_open:
            conn.close()


class JobCancelled(RuntimeError):
    pass


def _check_job(cancel_event, deadline: float, external_error=None):
    if cancel_event.is_set():
        raise JobCancelled("Processamento cancelado.")
    if time.monotonic() >= deadline:
        raise TimeoutError("Tempo global do job excedido.")
    if external_error is not None:
        message = external_error()
        if message:
            raise RuntimeError("Subscriber: " + message)


def shutdown_processes(processes, timeout=PROCESS_TERMINATE_TIMEOUT_SECONDS):
    """Finaliza filhos vivos sem bloquear indefinidamente o coordenador."""
    alive = [process for process in processes if process.is_alive()]
    for process in alive:
        process.terminate()
    deadline = time.monotonic() + timeout
    for process in alive:
        process.join(timeout=max(0, deadline - time.monotonic()))

    stubborn = [process for process in alive if process.is_alive()]
    for process in stubborn:
        if hasattr(process, "kill"):
            process.kill()
        else:
            process.terminate()
    deadline = time.monotonic() + timeout
    for process in stubborn:
        process.join(timeout=max(0, deadline - time.monotonic()))
    if any(process.is_alive() for process in stubborn):
        raise RuntimeError("Nao foi possivel encerrar todos os workers.")


def _wait_workers(processes, cancel_event, deadline, external_error=None):
    while any(process.is_alive() for process in processes):
        _check_job(cancel_event, deadline, external_error)
        for process in processes:
            if process.is_alive():
                process.join(timeout=min(0.05, max(0, deadline - time.monotonic())))
        failed = [process for process in processes if process.exitcode not in (None, 0)]
        if failed:
            raise RuntimeError("Pelo menos um worker terminou com erro.")
    if any(process.exitcode != 0 for process in processes):
        raise RuntimeError("Pelo menos um worker terminou com erro.")


def execute_job(
    file_path,
    keywords,
    job_id,
    subscriber_ready,
    cancel_event,
    status_callback=None,
    subscriber_error=None,
    timeout=JOB_TIMEOUT_SECONDS,
):
    """Executa o pipeline MOM sem acessar widgets Tkinter."""
    processes = []
    prepared = False
    original_error = None
    cleanup_error = None
    expected = None
    deadline = time.monotonic() + timeout
    status_callback = status_callback or (lambda _message: None)

    try:
        prepared = True
        prepare_job(job_id) # Prepara a fila de tarefas exclusivas daquele job, para que os workers possam consumir.
        ready_deadline = min(deadline, time.monotonic() + DASHBOARD_READY_TIMEOUT_SECONDS)
        while not subscriber_ready.wait(timeout=0.1): # Epera o subscriver do dashboard estar pronto para receber mensagens de resultado.
            _check_job(cancel_event, deadline, subscriber_error)
            if time.monotonic() >= ready_deadline:
                raise TimeoutError("Dashboard nao conseguiu assinar o topico a tempo.")
        _check_job(cancel_event, deadline, subscriber_error)

        ctx = multiprocessing.get_context("spawn")
        for number in range(1, WORKERS + 1): # Cria os 3 workers
            process = ctx.Process(
                target=run_worker,
                args=(job_id, keywords, number),
                name=f"mom-worker-{job_id}-{number}",
            )
            process.start()
            processes.append(process)

        status_callback("Leitores pares e impares enviando linhas ao RabbitMQ...")
        _check_job(cancel_event, deadline, subscriber_error)
        pool = ThreadPoolExecutor(max_workers=2) # Cria 2 threads de leitura
        futures = [
            pool.submit(read_and_publish, file_path, job_id, 0, cancel_event, deadline),
            pool.submit(read_and_publish, file_path, job_id, 1, cancel_event, deadline),
        ]
        try:
            pending = set(futures)
            while pending:
                _check_job(cancel_event, deadline, subscriber_error)
                failed_workers = [p for p in processes if p.exitcode not in (None, 0)]
                if failed_workers:
                    raise RuntimeError("Pelo menos um worker terminou com erro.")
                done, pending = wait(pending, timeout=0.1, return_when=FIRST_EXCEPTION)
                for future in done:
                    future.result()
            expected = sum(future.result() for future in futures)
        finally:
            if cancel_event.is_set():
                for future in futures:
                    future.cancel()
            pool.shutdown(wait=True, cancel_futures=True)

        _check_job(cancel_event, deadline, subscriber_error)
        status_callback(f"{expected} linhas enviadas. Esperando workers finalizarem...")
        send_stops(job_id, WORKERS)
        _wait_workers(processes, cancel_event, deadline, subscriber_error)
        publish_finished(job_id, expected)
    except PublishCancelled as exc:
        original_error = JobCancelled(str(exc))
    except Exception as exc:
        original_error = exc
    finally:
        cancel_event.set()
        try:
            shutdown_processes(processes)
        except Exception as exc:
            if original_error is None:
                original_error = exc
            else:
                cleanup_error = exc
        if prepared:
            try:
                delete_task_queue(job_id)
            except Exception as exc:
                if original_error is None:
                    original_error = exc
                elif cleanup_error is None:
                    cleanup_error = exc

    if original_error is not None:
        if cleanup_error is not None:
            print(f"Falha adicional durante a limpeza do job {job_id}: {cleanup_error}", flush=True)
        raise original_error
    return expected


class Client(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("Projeto 3 | Cliente MOM")
        self.geometry("630x320")
        self.resizable(False, False)
        self.file_path = tk.StringVar()
        self.keywords = tk.StringVar(value="python, java, computacao")
        self.status = tk.StringVar(value="Escolha um arquivo de texto e as palavras-chave.")
        self.ui_messages = queue.Queue()
        self.active_cancel_event = None
        self.active_thread = None
        self.active_dashboard = None
        self.close_requested = False

        box = ttk.Frame(self, padding=22)
        box.pack(fill="both", expand=True)
        ttk.Label(box, text="Contador paralelo de palavras", font=("Segoe UI", 17, "bold")).pack(anchor="w")
        ttk.Label(box, text="MOM | RabbitMQ | 2 produtores | 3 workers | dashboard").pack(anchor="w", pady=(3, 20))

        ttk.Label(box, text="Arquivo de entrada (.txt)").pack(anchor="w")
        file_row = ttk.Frame(box)
        file_row.pack(fill="x", pady=(3, 12))
        ttk.Entry(file_row, textvariable=self.file_path).pack(side="left", fill="x", expand=True)
        ttk.Button(file_row, text="Procurar", command=self.select_file).pack(side="left", padx=(8, 0))
        ttk.Label(box, text="Palavras-chave (separadas por virgula)").pack(anchor="w")
        ttk.Entry(box, textvariable=self.keywords).pack(fill="x", pady=(3, 15))

        self.start_button = ttk.Button(box, text="Iniciar processamento", command=self.start_job)
        self.start_button.pack(anchor="w")
        ttk.Separator(box).pack(fill="x", pady=(16, 10))
        ttk.Label(box, textvariable=self.status, wraplength=570).pack(anchor="w")
        self.protocol("WM_DELETE_WINDOW", self.close)
        self.after(80, self._poll_ui_messages)

    def select_file(self):
        selected = filedialog.askopenfilename(
            title="Selecione um arquivo TXT", filetypes=[("Arquivos texto", "*.txt"), ("Todos", "*.*")]
        )
        if selected:
            self.file_path.set(selected)

    def _post_ui(self, kind: str, payload=None):
        self.ui_messages.put((kind, payload))

    def _poll_ui_messages(self):
        try:
            while True:
                kind, payload = self.ui_messages.get_nowait()
                if kind == "status":
                    self.status.set(payload)
                elif kind == "done":
                    self.active_thread = None
                    self.active_cancel_event = None
                    self.active_dashboard = None
                    if self.close_requested:
                        self.destroy()
                        return
                    self.start_button.configure(state="normal")
        except queue.Empty:
            pass
        if self.close_requested and self.active_thread is None:
            self.destroy()
            return
        self.after(80, self._poll_ui_messages)

    def start_job(self):
        file_path = Path(self.file_path.get().strip())
        keywords = normalize_keywords(self.keywords.get())
        if not file_path.is_file():
            messagebox.showerror("Arquivo invalido", "Selecione um arquivo de texto existente.")
            return
        if not keywords:
            messagebox.showerror("Sem palavras", "Informe ao menos uma palavra-chave.")
            return
        job_id = uuid.uuid4().hex[:12]
        cancel_event = threading.Event()
        self.start_button.configure(state="disabled")
        dashboard = Dashboard(
            self, job_id, keywords, on_close=cancel_event.set
        )
        self.active_cancel_event = cancel_event
        self.active_dashboard = dashboard
        self.status.set("Configurando broker, subscriber e workers...")
        thread = threading.Thread( # Cria a thread coordenadora
            target=self._run_job,
            args=(str(file_path), keywords, job_id, dashboard, cancel_event),
            daemon=True,
        )
        self.active_thread = thread
        thread.start()

    def _run_job(self, file_path, keywords, job_id, dashboard, cancel_event):
        try:
            expected = execute_job(
                file_path,
                keywords,
                job_id,
                dashboard.ready,
                cancel_event,
                status_callback=lambda message: self._post_ui("status", message),
                subscriber_error=lambda: dashboard.listener_error,
            )
            self._post_ui("status", f"Processamento concluido: {expected} linhas.")
        except JobCancelled:
            self._post_ui("status", "Processamento cancelado com seguranca.")
        except Exception as exc:
            message = str(exc)
            self._post_ui("status", "Falha no processamento: " + message)
            dashboard.report_error(message)
        finally:
            self._post_ui("done")

    def close(self):
        if self.close_requested:
            return
        self.close_requested = True
        self.start_button.configure(state="disabled")
        if self.active_cancel_event is not None:
            self.status.set("Encerrando o job e os workers...")
            self.active_cancel_event.set()
        if self.active_dashboard is not None and not self.active_dashboard.closed_event.is_set():
            self.active_dashboard.close()
        if self.active_thread is None:
            self.destroy()


def main():
    multiprocessing.freeze_support()
    app = Client()
    app.mainloop()


if __name__ == "__main__":
    main()
