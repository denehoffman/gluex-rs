# Barlow comparisons

Use `gluex.systematics.barlow()` to compare one nominal estimate with one systematic variation. The result reports the signed shift `variation − nominal`, the standard deviation of that shift, and its absolute standardized size. Choose the uncertainty method explicitly. You decide how to interpret the comparison and whether to include the shift in a systematic uncertainty budget. [Barlow’s discussion of analysis checks](https://arxiv.org/html/hep-ex/0207026v1#S4)

```python
from gluex.systematics import BarlowStatus, BarlowUncertainty, barlow

nominal_draws = {10: 10.0, 11: 11.0, 12: 9.0, 13: None}
variation_draws = {12: 12.0, 10: 9.0, 11: 12.0, 13: 10.0}
comparison = barlow(
    10.0,
    11.5,
    uncertainty=BarlowUncertainty.from_paired_draws(nominal_draws, variation_draws),
)

if comparison.status == BarlowStatus.EVALUATED:
    print(comparison.shift, comparison.shift_uncertainty, comparison.standardized_shift)
    print(comparison.matched_draw_count)
```

Pass mappings from draw IDs to fit estimates. Use the same ID for the same bootstrap resample in both fits. The example pairs draws 10, 11, and 12. Their differences are −1, 1, and 3, with a sample standard deviation of 2 and a standardized central shift of 0.75. Omit failed fits from the mappings or use `None`. Nonfinite draw estimates are also skipped. The nominal and variation estimates passed to `barlow()` must be finite.

| Uncertainty method | When to use it | Shift uncertainty |
| --- | --- | --- |
| `BarlowUncertainty.from_paired_draws(nominal_draws, variation_draws)` | You have fit estimates for shared bootstrap draws. | Sample standard deviation of the matched differences with `ddof=1`. |
| `BarlowUncertainty.from_covariance(nominal_variance=…, variation_variance=…, covariance=…)` | You know the joint covariance of the two estimates. | Square root of the sum of the variances minus twice the covariance. |
| `BarlowUncertainty.difference_of_variances(nominal_variance=…, variation_variance=…)` | The smaller of the two variances represents the covariance, as in the classic nested-sample case. | Square root of the absolute difference of the variances. |

Use squared units of the estimate for the variance and covariance arguments. `comparison.method` records the method chosen. `comparison.matched_draw_count` is `None` for the covariance and difference-of-variances methods.

| `comparison.status` | Meaning | `comparison.standardized_shift` |
| --- | --- | --- |
| `BarlowStatus.EVALUATED` | The shift has positive uncertainty. | Absolute shift divided by its uncertainty. |
| `BarlowStatus.IDENTICAL` | Both the shift and uncertainty are zero. | `0.0` |
| `BarlowStatus.ZERO_UNCERTAINTY` | The shift is nonzero and its uncertainty is zero. | `None` |
| `BarlowStatus.INSUFFICIENT_PAIRS` | Fewer than two valid draws match. The shift is available and its uncertainty is `None`. | `None` |
