# Select waves with regularization

The [runnable example](../examples/ksks_regularization.py) fits polarized `γp → K_S K_S p` in a single 1.50–1.55 GeV kaon-pair mass bin. It generates pseudo-data with `S+0+` and `D+2+`, then starts the fit with eight candidate waves. The pool contains S and D waves with both reflectivities and nonnegative orbital projections. The toy assumes ideal acceptance and uses an independent weighted phase-space sample to normalize the likelihood.

Run from the gluex-rs checkout with gluex-rs and laddu 0.35 installed.

```console
python examples/ksks_regularization.py
```

The example reports the full model followed by each distinct wave set in the order it first appeared in the scan. Each row shows the number of free parameters, training and validation scores, AIC, BIC, and fit status. You decide which wave set to use.

Use `--criterion validation`, `--criterion aic`, or `--criterion bic` to sort the refits by one column. Sorting only changes the order of the rows. Use `--json` to inspect the scan magnitudes and fitted parameters for every converged refit.

Use `--seed` to change the generated sample. For example, this command doubles the sample sizes and changes the magnitude cutoff.

```console
python examples/ksks_regularization.py --sample-scale 2 --magnitude-cutoff 0.10
```

`--sample-scale` multiplies the three data sample sizes, the accepted MC size, and the penalty strengths by the same factor. The likelihood sums over training events, so scaling the strengths keeps the nominal penalty per event fixed.

The base seed generates the accepted MC. The next three seeds generate independent training, validation, and test samples. Each generated event contributes one row. For Analysis Tree data, assign each physical event to a single partition using its event identity, such as the exact `(run_number, event_number)` columns for recorded data. Then carry all of its selected combinations into that partition.

## Scan, refit, and score

1. **Fix the scale.** The shape-only `laddu.NLL` depends on relative intensities. The GlueX model fixes the `S+0+` reference magnitude to one and its phase to zero.
2. **Scan the penalties on the training sample.** `laddu.LassoPenalty` penalizes the absolute values of the free wave magnitudes, and `laddu.RidgePenalty` penalizes their squares. The phases remain free. Each scan row shows the strength, convergence status, proposed waves, and the unpenalized training objective evaluated at the penalized solution. [laddu likelihoods and penalties](https://github.com/denehoffman/laddu/blob/v0.35.2/docs/tutorials/likelihoods.md)
3. **Refit the candidate wave sets.** The example keeps the reference wave and every wave whose penalized magnitude meets the cutoff, which defaults to 0.05. Include the full model as a baseline. Rebuild each distinct candidate model and fit it on the training sample with the penalty removed. Dropping a wave this way removes both its magnitude and phase from the fit. A reference-only model is already fixed.
4. **Compare the refits.** Validation evaluates each fitted model on the same independent events. AIC and BIC use the unpenalized training fit through `FitResult.aic` and `FitResult.bic`. This toy has one observed row per physical event. The reported `*_nll` values use laddu's `Q = −2 ln L` convention. Compare values within a column so the sample and likelihood convention stay the same.

With the default seed, the two-wave and three-wave refits differ in validation Q by about `9 × 10⁻⁸`. The extra `D+0+` wave passed the cutoff during the scan, then its magnitude went to zero in the unpenalized refit. Its magnitude and phase still count as free parameters in the model. The phase has no physical meaning at zero magnitude.

## Evaluate a wave set on the test sample

Once you have chosen a wave set, rerun with the same seed, sample scale, and cutoff. Pass all the labels from that row, including the reference wave, separated by spaces. This command tests the injected pair with the default settings.

```console
python examples/ksks_regularization.py --test-waves S+0+ D+2+
```

Only the requested refit is scored on the test events. The report prints its fitted coefficients and test Q. In the JSON output, only that refit has a `test_nll` field. Reserve this step for the final check so the test events stay independent of your choice.

Guegan et al. discuss regularization as a way to select amplitudes in a Dalitz-plot analysis. [Model selection for amplitude analysis](https://arxiv.org/abs/1505.05133)

The same scan and refit pattern can be used with other models. Event-grouped partitioning and recording repeated fit results are candidates for reuse if more examples need them. The wave activity rule depends on the model's parameterization.
