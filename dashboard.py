"""Dashboard Tkinter: subscriber independente, atualiza totais em tempo real."""
import json
import queue
import threading
import tkinter as tk
from tkinter import ttk

from config import EXCHANGE, connection, declare_exchange, routing_key


def _validate_result_message(message):
    if not isinstance(message, dict):
        raise TypeError("resultado JSON deve ser um objeto")
    kind = message.get("kind")
    if kind == "count":
        if not isinstance(message.get("line_number"), int):
            raise TypeError("line_number invalido")
        if not isinstance(message.get("worker"), int):
            raise TypeError("worker invalido")
        counts = message.get("counts")
        if not isinstance(counts, dict) or not all(
            isinstance(word, str) and isinstance(value, int)
            for word, value in counts.items()
        ):
            raise TypeError("counts invalido")
    elif kind == "finish":
        if not isinstance(message.get("expected_lines"), int):
            raise TypeError("expected_lines invalido")
    else:
        raise ValueError("kind de resultado desconhecido")
    return message


class Dashboard(tk.Toplevel):
    def __init__(self, master, job_id: str, keywords: list[str], on_close=None):
        super().__init__(master)
        self.title("Projeto MOM | Dashboard")
        self.geometry("590x460")
        self.minsize(490, 380)
        self.job_id = job_id
        self.keywords = keywords
        self.totals = dict.fromkeys(keywords, 0)
        self.worker_counts = {1: 0, 2: 0, 3: 0}
        self.seen_lines = set()  # Evita contagem duplicada se houver redelivery.
        self.expected = None
        self.ready = threading.Event()
        self.stop_event = threading.Event()
        self.closed_event = threading.Event()
        self.failure_event = threading.Event()
        self.startup_error = None
        self.listener_error = None
        self.on_close = on_close
        self.messages = queue.Queue()
        self.word_labels = {}
        self._poll_after_id = None
        self._closed = False

        frame = ttk.Frame(self, padding=20)
        frame.pack(fill="both", expand=True)
        ttk.Label(frame, text="Contagem de palavras", font=("Segoe UI", 18, "bold")).pack(anchor="w")
        ttk.Label(frame, text="Atualizacao por mensagens do RabbitMQ").pack(anchor="w", pady=(0, 16))

        self.status = tk.StringVar(value="Conectando o subscriber ao broker...")
        ttk.Label(frame, textvariable=self.status).pack(anchor="w", pady=(0, 12))

        table_container = ttk.Frame(frame)
        table_container.pack(fill="both", expand=True)
        canvas = tk.Canvas(table_container, highlightthickness=0)
        scrollbar = ttk.Scrollbar(table_container, orient="vertical", command=canvas.yview)
        inner = ttk.Frame(canvas)
        inner.bind("<Configure>", lambda _: canvas.configure(scrollregion=canvas.bbox("all")))
        canvas.create_window((0, 0), window=inner, anchor="nw")
        canvas.configure(yscrollcommand=scrollbar.set)
        canvas.pack(side="left", fill="both", expand=True)
        scrollbar.pack(side="right", fill="y")
        for index, word in enumerate(keywords):
            ttk.Label(inner, text=word, font=("Segoe UI", 12)).grid(row=index, column=0, sticky="w", pady=5, padx=(0, 40))
            value = tk.StringVar(value="0")
            self.word_labels[word] = value
            ttk.Label(inner, textvariable=value, font=("Segoe UI", 12, "bold")).grid(row=index, column=1, sticky="e", pady=5)

        self.progress = tk.StringVar(value="Linhas processadas: 0")
        self.workers = tk.StringVar(value="Workers: 1=0 | 2=0 | 3=0")
        ttk.Separator(frame).pack(fill="x", pady=(12, 10))
        ttk.Label(frame, textvariable=self.progress).pack(anchor="w")
        ttk.Label(frame, textvariable=self.workers).pack(anchor="w", pady=(6, 0))
        self.protocol("WM_DELETE_WINDOW", self.close)

        self.listener = threading.Thread(target=self._subscribe, daemon=True) # comunicação com o rabbitMQ
        self.listener.start()
        self._poll_after_id = self.after(80, self._poll_messages) # Verifica periodicamente as mensagens recebidas para atuaizar a interface

    def _subscribe(self):
        conn = None
        try:
            conn = connection()
            channel = conn.channel()
            declare_exchange(channel)
            # Fila exclusiva por dashboard: recebera apenas o job atual.
            reply = channel.queue_declare(queue="", exclusive=True)
            temporary_queue = reply.method.queue
            channel.queue_bind(
                queue=temporary_queue,
                exchange=EXCHANGE,
                routing_key=routing_key(self.job_id, "#"),
            )
            self.ready.set()  # Agora o cliente pode liberar os produtores.
            for method, _properties, body in channel.consume(
                queue=temporary_queue, auto_ack=False, inactivity_timeout=0.25
            ):
                if self.stop_event.is_set():
                    break
                if method is not None:
                    try:
                        message = json.loads(body.decode("utf-8"))
                        _validate_result_message(message)
                        # O ACK ocorre depois da copia para a fila interna. Isso evita
                        # perda na thread AMQP, mas nao garante exibicao antes do fechamento.
                        self.messages.put(message)
                        channel.basic_ack(delivery_tag=method.delivery_tag)
                    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as exc:
                        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                        raise ValueError(f"Mensagem de resultado invalida: {exc}") from exc
            channel.cancel()
        except Exception as exc:
            if not self.stop_event.is_set():
                self.listener_error = str(exc)
                self.failure_event.set()
                if not self.ready.is_set():
                    self.startup_error = self.listener_error
                self.messages.put({"kind": "error", "message": self.listener_error})
        finally:
            self.ready.set()
            if conn is not None and conn.is_open:
                conn.close()

    def _poll_messages(self):
        self._poll_after_id = None
        if self._closed:
            return
        changed = False
        for _ in range(500):
            try:
                message = self.messages.get_nowait()
            except queue.Empty:
                break
            kind = message.get("kind")
            if kind == "count":
                line_id = (self.job_id, message["line_number"])
                if line_id in self.seen_lines:
                    continue
                self.seen_lines.add(line_id)
                for word, value in message["counts"].items():
                    if word in self.totals:
                        self.totals[word] += value
                worker = message["worker"]
                self.worker_counts[worker] = self.worker_counts.get(worker, 0) + 1
                changed = True
            elif kind == "finish":
                self.expected = message["expected_lines"]
                changed = True
            elif kind == "error":
                self.status.set("Erro: " + message["message"])

        if changed:
            for word, total in self.totals.items():
                self.word_labels[word].set(str(total))
            processed = len(self.seen_lines)
            self.progress.set(
                f"Linhas processadas: {processed}" +
                (f" / {self.expected}" if self.expected is not None else "")
            )
            self.workers.set("Workers: " + " | ".join(
                f"{n}={count}" for n, count in sorted(self.worker_counts.items())
            ))
            if self.expected is not None and processed >= self.expected:
                self.status.set("Concluido! Todas as linhas foram contabilizadas.")
            else:
                self.status.set("Processando e recebendo resultados...")
        if not self._closed:
            self._poll_after_id = self.after(80, self._poll_messages)

    def report_error(self, message: str):
        self.messages.put({"kind": "error", "message": message})

    def close(self):
        if self._closed:
            return
        self._closed = True
        self.closed_event.set()
        self.stop_event.set()
        if self.on_close is not None:
            self.on_close()
        if self._poll_after_id is not None:
            try:
                self.after_cancel(self._poll_after_id)
            except tk.TclError:
                pass
            self._poll_after_id = None
        self.destroy()
