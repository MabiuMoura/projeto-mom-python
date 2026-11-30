"""Separacao das linhas pares e impares, sem dependencia do broker."""
from pathlib import Path
from collections.abc import Iterator


def iter_partitioned_lines(file_path: str | Path, parity: int) -> Iterator[tuple[int, str]]:
    """Gera (numero, texto) apenas das linhas solicitadas (1=impares; 0=pares)."""
    if parity not in (0, 1):
        raise ValueError("parity deve ser 0 (pares) ou 1 (impares).")
    with open(file_path, "r", encoding="utf-8-sig") as source:
        for line_number, line in enumerate(source, start=1):
            if line_number % 2 == parity:
                yield line_number, line.rstrip("\r\n")
