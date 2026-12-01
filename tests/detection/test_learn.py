"""pa learn's robust estimators (detection/learn.py): what they keep and what they set aside."""
from pipeline_agent.detection.learn import robust_extremes

K, FLOOR = 6.0, 0.05


def _symmetric(values, k, floor):
    """The first version: one MAD for both sides."""
    import statistics
    from pipeline_agent.detection.learn import _slog
    ys = [_slog(v) for v in values]
    med = statistics.median(ys)
    scale = max(1.4826 * statistics.median(abs(y - med) for y in ys), floor)
    return [i for i, y in enumerate(ys) if abs(y - med) > k * scale]


def test_skewed_clean_history_keeps_its_genuine_tail():
    """Found migrating the first workspace: a weekly rhythm, five busy days around 2650 and two
    quiet days spread over 1850..2250. One MAD for both sides is sized by the tight busy days and
    set the quietest genuine day aside; the double MAD sizes each side by its own spread."""
    days = []
    for week in range(13):
        days += [2600 + (week * 7 + d) % 5 * 20 for d in range(5)]           # busy, tight
        days += [1850 + week * 30, 1900 + week * 27]                           # quiet, spread out
    assert _symmetric(days, K, FLOOR)                                          # the old fence failed
    lo, hi, aside = robust_extremes(days, K, FLOOR)
    assert (lo, hi, aside) == (min(days), max(days), [])


def test_contamination_is_still_set_aside_on_either_side():
    clean = [100 + (i % 7) * 3 for i in range(60)]
    bad = [0, 1, 2, 9000, 12000]                                    # a broken feed, a unit blow-up
    lo, hi, aside = robust_extremes(clean + bad, K, FLOOR)
    assert (lo, hi) == (min(clean), max(clean))
    assert sorted(aside) == list(range(60, 65))


def test_contamination_up_to_a_quarter_on_one_side():
    clean = [1000 + (i % 11) * 10 for i in range(76)]
    bad = [10] * 24                                                 # 24% of periods near-empty
    lo, _, aside = robust_extremes(clean + bad, K, FLOOR)
    assert lo == min(clean) and len(aside) == 24
