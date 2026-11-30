"""Logica de contagem independente do RabbitMQ: simples de testar."""
import re


def normalize_keywords(raw: str) -> list[str]:
    """Separa termos por virgula e elimina repeticoes (sem diferenciar maiusculas)."""
    result = []
    seen = set()
    for part in raw.split(","):
        word = part.strip()
        if word and word.casefold() not in seen:
            result.append(word)
            seen.add(word.casefold())
    return result


def count_keywords(line: str, keywords: list[str]) -> dict[str, int]:
    """Conta palavras/expressoes completas, sem diferenciar maiusculas.

    'Java' nao conta dentro de 'JavaScript'. Uma expressao de varias
    palavras pode ser pesquisada, desde que nao seja quebrada entre linhas.
    """
    return {
        keyword: sum(
            1
            for _ in re.finditer(
                rf"(?<!\w){re.escape(keyword)}(?!\w)", line, flags=re.IGNORECASE
            )
        )
        for keyword in keywords
    }
