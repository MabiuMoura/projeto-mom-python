from counter import normalize_keywords, count_keywords


def test_keywords_clean_and_deduplicate():
    assert normalize_keywords(" Python, java, PYTHON, , Computacao ") == [
        "Python", "java", "Computacao"
    ]


def test_whole_words_and_case_insensitive():
    assert count_keywords("Python python PYTHON JavaScript Java.", ["Python", "Java"]) == {
        "Python": 3, "Java": 1
    }


def test_phrase_and_punctuation():
    assert count_keywords("computacao paralela; computacao distribuida", ["computacao paralela", "Java"]) == {
        "computacao paralela": 1, "Java": 0
    }


def test_accents_are_not_removed():
    assert count_keywords("computação computacao", ["computação"]) == {"computação": 1}


def test_empty_line():
    assert count_keywords("", ["Python"]) == {"Python": 0}
