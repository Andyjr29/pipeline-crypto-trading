from src.report import END, START, inject, number


def test_inject_replaces_only_between_markers():
    readme = f"avant\n{START}\nancien\n{END}\naprès"
    once = inject(readme, "neuf")
    assert once == f"avant\n{START}\nneuf\n{END}\naprès"
    assert inject(once, "neuf") == once


def test_french_number_format():
    assert number(34888) == "34 888"
    assert number(1234.56, 1) == "1 234,6"
