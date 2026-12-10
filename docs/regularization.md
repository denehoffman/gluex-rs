# Select waves with regularization

The [runnable example](../examples/ksks_regularization.py) fits polarized `γp → K_S K_S p` in a single 1.50–1.55 GeV kaon-pair mass bin. It generates pseudo-data with `S+0+` and `D+2+`, then starts the fit with eight candidate waves. The pool contains S and D waves with both reflectivities and nonnegative orbital projections. The toy assumes ideal acceptance and uses an independent weighted phase-space sample to normalize the likelihood.

Run from the gluex-rs checkout with gluex-rs and laddu 0.31 installed.

```console
python examples/ksks_regularization.py
```

The output shows the penalty scan, the unpenalized refits ranked by their validation scores, and the selected coefficients alongside the test score. Pass `--json` for JSON lines with all scan magnitudes and fit records. To change the generated sample, use `--seed`. To compare more events and a different magnitude cutoff, run:

```console
python examples/ksks_regularization.py --sample-scale 2 --magnitude-cutoff 0.10
```

`--sample-scale` multiplies the three data sample sizes, the accepted MC size, and the penalty strengths by the same factor. The likelihood sums over training events, so scaling the strengths keeps the nominal penalty per event fixed.

The base seed generates the accepted MC. The next three seeds generate independent training, validation, and test samples. Each generated event contributes one row. For Analysis Tree data, assign each physical event to a single partition using its event identity, such as the exact `(run_number, event_number)` columns for recorded data. Then carry all of its selected combinations into that partition.

## Scan, refit, and score

1. **Fix the scale.** The shape-only `laddu.NLL` depends on relative intensities. The GlueX model fixes the `S+0+` reference magnitude to one and its phase to zero.
2. **Scan the penalties on the training sample.** `laddu.LassoPenalty` penalizes the absolute values of the free wave magnitudes, and `laddu.RidgePenalty` penalizes their squares. The phases remain free. Each scan row shows the strength, convergence status, proposed waves, and the unpenalized training objective evaluated at the penalized solution. [laddu likelihoods and penalties](https://github.com/denehoffman/laddu/blob/v0.31.0/docs/tutorials/likelihoods.md)
3. **Refit the candidate wave sets.** The example keeps the reference wave and every wave whose penalized magnitude meets the cutoff, which defaults to 0.05. Include the full model as a baseline. Rebuild each distinct candidate model and fit it on the training sample with the penalty removed. Dropping a wave this way removes both its magnitude and phase from the fit. A reference-only model is already fixed.
4. **Choose by validation objective.** Evaluate the unpenalized refits on the same validation events and select the lowest valid score. Score that fitted model once on the separate test sample. The reported `*_nll` values use laddu's `−2 ln L` convention. Compare objectives within a shared sample and normalization convention.

With a laddu build exposing `FitResult.aic` and `FitResult.bic`, the
refit table and JSON also include both information criteria. The scores
use the shared training sample and its unpenalized fit. Choose a criterion
with `--criterion aic` or `--criterion bic`. The validation and test scores
are still reported. Use the same observation set and likelihood convention
when comparing fits. This toy uses one observed row per physical event.

With the default seed, the scan proposes the injected two-wave model. The table also shows a three-wave refit with almost the same validation score and an extra `D+0+` whose refitted magnitude is zero. The script marks the smallest numerical validation score with `*`. Look at the score differences and the selected coefficients together to see what changed between the models. The strength grid and magnitude cutoff are choices for this toy.

Guegan et al. discuss regularization as a way to select amplitudes in a Dalitz-plot analysis. [Model selection for amplitude analysis](https://arxiv.org/abs/1505.05133)

The same scan and refit pattern can be used with other models. Event-grouped partitioning and recording repeated fit results are candidates for reuse if more examples need them. The wave activity rule depends on the model's parameterization.
