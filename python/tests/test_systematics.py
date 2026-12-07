"""Check the Barlow diagnostic against known shifts and uncertainty estimates."""

from math import inf, nan, sqrt
from types import MappingProxyType

import pytest
from gluex.systematics import BarlowMethod, BarlowResult, BarlowStatus, BarlowUncertainty, barlow


def test_paired_draws_use_valid_matches_by_id():
    nominal = {10: 3.0, 20: 5.0, 30: 8.0, 40: None, 50: 9.0, 60: 13.0, 70: inf}
    variation = MappingProxyType({
        30: 11.0, 10: 2.0, 20: 6.0, 40: 0.0, 50: nan, 70: 2.0, 80: 100.0,
    })
    uncertainty = BarlowUncertainty.from_paired_draws(nominal, variation)
    result = barlow(10.0, 8.0, uncertainty=uncertainty)

    assert isinstance(result, BarlowResult)
    assert result.shift == -2.0
    assert result.shift_uncertainty == pytest.approx(2.0)
    assert result.standardized_shift == pytest.approx(1.0)
    assert result.method == uncertainty.method == BarlowMethod.PAIRED_DRAWS
    assert result.status == BarlowStatus.EVALUATED
    assert result.matched_draw_count == 3


@pytest.mark.parametrize(("variation", "count"), [({}, 0), ({("seed", 1): 15.0}, 1)])
def test_paired_draws_report_insufficient_pairs(variation, count):
    nominal = {("seed", 1): 10.0}
    result = barlow(10.0, 15.0, uncertainty=BarlowUncertainty.from_paired_draws(nominal, variation))
    assert result.shift == 5.0
    assert result.shift_uncertainty is None
    assert result.standardized_shift is None
    assert result.status == BarlowStatus.INSUFFICIENT_PAIRS
    assert result.matched_draw_count == count


def test_joint_covariance_and_classic_barlow_use_distinct_uncertainties():
    joint = BarlowUncertainty.from_covariance(
        nominal_variance=4.0, variation_variance=9.0, covariance=-3.0,
    )
    classic = BarlowUncertainty.difference_of_variances(nominal_variance=9.0, variation_variance=4.0)
    joint_result = barlow(1.0, 4.0, uncertainty=joint)
    classic_result = barlow(1.0, 4.0, uncertainty=classic)
    assert joint_result.method == BarlowMethod.JOINT_COVARIANCE
    assert joint_result.shift_uncertainty == pytest.approx(sqrt(19.0))
    assert joint_result.standardized_shift == pytest.approx(3.0 / sqrt(19.0))
    assert joint_result.matched_draw_count is None
    assert classic_result.method == BarlowMethod.DIFFERENCE_OF_VARIANCES
    assert classic_result.shift_uncertainty == pytest.approx(sqrt(5.0))
    assert classic_result.standardized_shift == pytest.approx(3.0 / sqrt(5.0))
    assert classic_result.matched_draw_count is None


def test_zero_uncertainty_distinguishes_equal_and_unequal_estimates():
    uncertainty = BarlowUncertainty.from_covariance(
        nominal_variance=9.0, variation_variance=9.0, covariance=9.0,
    )
    identical = barlow(1.0, 1.0, uncertainty=uncertainty)
    different = barlow(1.0, 3.0, uncertainty=uncertainty)
    assert identical.shift_uncertainty == different.shift_uncertainty == 0.0
    assert identical.status == BarlowStatus.IDENTICAL
    assert identical.standardized_shift == 0.0
    assert different.status == BarlowStatus.ZERO_UNCERTAINTY
    assert different.standardized_shift is None


def test_barlow_rejects_invalid_estimates_and_covariance():
    with pytest.raises(ValueError, match="variances must be finite and nonnegative"):
        BarlowUncertainty.difference_of_variances(nominal_variance=-1.0, variation_variance=2.0)
    with pytest.raises(ValueError, match="positive semidefinite"):
        BarlowUncertainty.from_covariance(nominal_variance=4.0, variation_variance=9.0, covariance=7.0)
    uncertainty = BarlowUncertainty.difference_of_variances(nominal_variance=1.0, variation_variance=2.0)
    with pytest.raises(ValueError, match="shift must be finite"):
        barlow(2.0, nan, uncertainty=uncertainty)


def test_uncertainties_remain_finite_when_intermediate_squares_overflow():
    paired = BarlowUncertainty.from_paired_draws({0: 0.0, 1: 0.0}, {0: -1e200, 1: 1e200})
    joint = BarlowUncertainty.from_covariance(
        nominal_variance=1e308, variation_variance=1e308, covariance=-1e308,
    )
    assert barlow(0.0, 1.0, uncertainty=paired).shift_uncertainty == pytest.approx(sqrt(2.0) * 1e200)
    assert barlow(0.0, 1.0, uncertainty=joint).shift_uncertainty == pytest.approx(2e154)
