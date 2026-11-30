from pathlib import Path

from counter import count_keywords
from reader import iter_partitioned_lines

SAMPLE = Path(__file__).resolve().parents[1] / "amostras" / "entrada.txt"


def test_even_odd_cover_every_line_once():
    even = list(iter_partitioned_lines(SAMPLE, 0))
    odd = list(iter_partitioned_lines(SAMPLE, 1))
    assert [n for n, _ in even] == [2, 4, 6, 8]
    assert [n for n, _ in odd] == [1, 3, 5, 7]
    assert sorted(n for n, _ in even + odd) == list(range(1, 9))


def test_sample_counts_across_both_readers():
    keywords = ["python", "java", "computacao"]
    totals = dict.fromkeys(keywords, 0)
    for parity in (0, 1):
        for _, line in iter_partitioned_lines(SAMPLE, parity):
            for keyword, value in count_keywords(line, keywords).items():
                totals[keyword] += value
    assert totals == {"python": 5, "java": 3, "computacao": 2}
