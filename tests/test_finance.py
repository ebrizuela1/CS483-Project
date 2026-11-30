import pytest

from tradingcs483.backtest import net_return, performance
from tradingcs483.config import DEFAULTS, validate
from tradingcs483.providers import monthly_ranges


def test_round_trip_costs_on_both_notionals():
    assert net_return(.10, 100) == pytest.approx(1.10 * .99 / 1.01 - 1)
    assert net_return(0.0, 10) < -.0019
    assert net_return(.02, 0) == pytest.approx(.02)


def test_drawdown_includes_starting_capital():
    result = performance([-.10, .05])
    assert result["max_drawdown"] == pytest.approx(-.10)
    assert result["total_return"] == pytest.approx(.90 * 1.05 - 1)
    assert performance([0, 0])["sharpe_zero_cash_rate"] is None


def test_dates_must_be_strictly_chronological():
    with pytest.raises(ValueError, match="Require start"):
        validate({**DEFAULTS, "validation_end": DEFAULTS["train_end"]})


def test_yahoo_is_not_used_for_multiyear_minutes():
    with pytest.raises(ValueError, match="daily pilot"):
        validate({**DEFAULTS, "interval": "1Min"})


def test_monthly_chunks_are_gapless_and_exclusive():
    assert list(monthly_ranges("2024-01-30", "2024-03-02")) == [
        ("2024-01-30", "2024-02-01"), ("2024-02-01", "2024-03-01"), ("2024-03-01", "2024-03-02")]
