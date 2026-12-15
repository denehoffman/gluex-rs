"""Compare regularized wave proposals and their unpenalized refits in a toy GlueX mass bin."""

from __future__ import annotations

import argparse
import json
from math import inf, isfinite
from typing import TYPE_CHECKING, Any, Literal

import gluex
import laddu as ld

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

DAUGHTERS = ("k_short_1", "k_short_2")
REFERENCE = gluex.pwa.TwoPseudoscalarWave(l=ld.L(0), m=ld.M(0), reflectivity=ld.Parity.POSITIVE)
SIGNAL = gluex.pwa.TwoPseudoscalarWave(l=ld.L(2), m=ld.M(2), reflectivity=ld.Parity.POSITIVE)
WAVES = tuple(
    gluex.pwa.TwoPseudoscalarWave(l=ld.L(orbital), m=ld.M(projection), reflectivity=reflectivity)
    for reflectivity in (ld.Parity.POSITIVE, ld.Parity.NEGATIVE)
    for orbital in (0, 2)
    for projection in range(orbital + 1)
)
MAGNITUDE_CUTOFF = 0.05
STRENGTHS = (0.0, 10.0, 40.0, 160.0, 640.0)
EXECUTION = ld.Execution("cpu", threads=1, mpi=False)
Criterion = Literal["validation", "aic", "bic"]


def generation_channel() -> ld.Channel:
    """Generate an ideal-acceptance sample in a single kaon-pair mass bin."""
    return ld.Channel(
        "gamma p -> K_S K_S p",
        edges=[
            ld.Edge(
                "beam", p4="beam", particle=ld.particles.PHOTON, output=True,
                initial_momentum=ld.InitialMomentum.uniform_energy(
                    low=8.2, high=8.8, direction=[0.0, 0.0, 1.0],
                ),
            ),
            ld.Edge(
                "target", particle=ld.particles.PROTON,
                p4=ld.Vec4(gluex.Particle.Proton.particle_mass(), 0.0, 0.0, 0.0),
                initial_momentum=ld.InitialMomentum.momentum([0.0, 0.0, 0.0]),
            ),
            ld.Edge("kaon_pair", mass_proposal=ld.MassProposal(1.50, high=1.55)),
            ld.Edge("proton", p4="proton", particle=ld.particles.PROTON, output=True),
            *(ld.Edge(name, p4=name, particle=ld.particles.K_SHORT, output=True) for name in DAUGHTERS),
        ],
        vertices=[
            ld.Vertex(
                "production", incoming=["beam", "target"], outgoing=["kaon_pair", "proton"],
                generation=ld.VertexProposal.t_exchange(incoming="beam", outgoing="kaon_pair"),
            ),
            ld.Vertex(
                "decay", incoming=["kaon_pair"], outgoing=DAUGHTERS,
                generation=ld.VertexProposal.isotropic(),
            ),
        ],
    )


def photoproduction(
    channel: ld.Channel, waves: tuple[gluex.pwa.TwoPseudoscalarWave, ...],
) -> ld.Model:
    return gluex.pwa.two_pseudoscalar_photoproduction(
        channel, daughters=DAUGHTERS, recoil="proton", waves=waves,
        reference=REFERENCE, polarization_magnitude=0.35, polarization_angle=0.0,
    )


def fit(likelihood: ld.Likelihood, seed: int) -> ld.FitResult:
    """Use the best converged restart, or report a failed solution if none converge."""
    fits = likelihood.fit_restarts(3, likelihood.default_parameters, seed=seed)
    return min(fits, key=lambda result: (not result.converged, result.objective))


def make_samples(
    channel: ld.Channel, seed: int, sample_scale: int, truth_parameters: dict[str, float],
) -> tuple[ld.Dataset, ld.Dataset, ld.Dataset, ld.Dataset]:
    generator = ld.Generator(channel)
    accepted_mc, _ = generator.weighted(8_000 * sample_scale, seed=seed, execution=EXECUTION)
    truth = photoproduction(channel, (REFERENCE, SIGNAL))
    training, validation, test = (
        generator.unweighted(
            size * sample_scale, truth, parameters=truth_parameters, execution=EXECUTION,
            seed=seed + offset, pilot_proposals=2_000, max_proposals=100_000 * sample_scale,
        )[0]
        for offset, size in enumerate((1_200, 800, 800), start=1)
    )
    return training, validation, test, accepted_mc


def match_test_waves(
    requested: Sequence[str] | None, candidates: Iterable[tuple[str, ...]],
) -> tuple[str, ...] | None:
    """Match a complete candidate in any order, preserving the model's wave order."""
    if requested is None:
        return None
    names = sorted(requested)
    for labels in candidates:
        if sorted(labels) == names:
            return labels
    msg = "use the complete list of waves from one refit, including the reference wave"
    raise ValueError(msg)


def run(
    seed: int, *, sample_scale: int = 1, magnitude_cutoff: float = MAGNITUDE_CUTOFF,
    criterion: Criterion | None = None, test_waves: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []

    def report(stage: str, **fields: object) -> None:
        records.append({"stage": stage, **fields})

    channel = generation_channel()
    truth_parameters = {f"{SIGNAL.label}_magnitude": 0.45, f"{SIGNAL.label}_phase": 0.8}
    training, validation, test, accepted_mc = make_samples(channel, seed, sample_scale, truth_parameters)
    fit_seed = seed + 4
    report(
        "samples", seed=seed, fit_seed=fit_seed, training=len(training),
        validation=len(validation), test=len(test), accepted_mc=len(accepted_mc),
        activity_threshold=magnitude_cutoff, sample_scale=sample_scale,
        candidate_waves=tuple(wave.label for wave in WAVES), truth=truth_parameters,
    )

    model = photoproduction(channel, WAVES)
    training_term = ld.NLL(model, data=training, accepted_mc=accepted_mc)
    unpenalized = ld.Likelihood([training_term], execution=EXECUTION)
    supports = {tuple(wave.label for wave in WAVES): WAVES}
    magnitude_names = {wave.label: f"{wave.label}_magnitude" for wave in WAVES if wave != REFERENCE}
    # The training objective is a sum over events, so scale the penalty grid with the sample.
    for name, penalty in (("lasso", ld.LassoPenalty), ("ridge", ld.RidgePenalty)):
        for base_strength in STRENGTHS:
            strength = base_strength * sample_scale
            regularized = ld.Likelihood(
                [training_term, penalty(list(magnitude_names.values()), lambda_=strength)],
                execution=EXECUTION,
            )
            result = fit(regularized, fit_seed)
            parameters = result.named_parameters
            magnitudes = {
                label: parameters[parameter]
                for label, parameter in magnitude_names.items()
            }
            active = tuple(
                wave for wave in WAVES
                if wave == REFERENCE or magnitudes[wave.label] >= magnitude_cutoff
            )
            labels = tuple(wave.label for wave in active)
            report(
                "scan", method=name, strength=strength, seed=fit_seed,
                converged=result.converged, outcome=result.outcome,
                training_nll=unpenalized.nll(parameters) if isfinite(result.objective) else None,
                magnitudes=magnitudes, active_waves=labels,
            )
            if result.converged and isfinite(result.objective):
                supports.setdefault(labels, active)

    requested = match_test_waves(test_waves, supports)
    refits: list[dict[str, Any]] = []
    for labels, waves in supports.items():
        candidate = photoproduction(channel, waves)
        training_likelihood = ld.Likelihood(
            [ld.NLL(candidate, data=training, accepted_mc=accepted_mc)], execution=EXECUTION,
        )
        # The reference-only model has no free parameters to refit.
        refit = fit(training_likelihood, fit_seed) if candidate.parameter_names else None
        converged = refit is None or refit.converged
        parameters = {} if refit is None else refit.named_parameters
        training_nll = training_likelihood.nll(parameters) if converged else None
        validation_nll = aic = bic = None
        if training_nll is not None and isfinite(training_nll):
            validation_likelihood = ld.Likelihood(
                [ld.NLL(candidate, data=validation, accepted_mc=accepted_mc)], execution=EXECUTION,
            )
            validation_nll = validation_likelihood.nll(parameters)
            # The fixed model has no complexity penalty and needs no optimizer.
            aic, bic = (training_nll, training_nll) if refit is None else (refit.aic, refit.bic)
        row: dict[str, Any] = {
            "stage": "refit", "active_waves": labels, "seed": fit_seed,
            "converged": converged, "outcome": "fixed" if refit is None else refit.outcome,
            "n_parameters": len(candidate.parameter_names),
            "parameters": parameters if converged else None,
            "training_nll": training_nll, "validation_nll": validation_nll, "aic": aic, "bic": bic,
        }
        if labels == requested:
            if not converged:
                msg = "the requested wave set did not converge"
                raise ValueError(msg)
            test_likelihood = ld.Likelihood(
                [ld.NLL(candidate, data=test, accepted_mc=accepted_mc)], execution=EXECUTION,
            )
            row["test_nll"] = test_likelihood.nll(parameters)
        refits.append(row)

    if criterion is not None:
        key = "validation_nll" if criterion == "validation" else criterion
        refits.sort(key=lambda row: row[key] if row[key] is not None else inf)
    records.extend(refits)
    return records


def format_score(score: float | None, digits: int = 4) -> str:
    return f"{score:.{digits}f}" if score is not None else "-"


def print_report(records: list[dict[str, Any]]) -> None:
    samples = records[0]
    signal_magnitude = f"{SIGNAL.label}_magnitude"
    signal_phase = f"{SIGNAL.label}_phase"
    print("GlueX kaon-pair wave comparison")
    print(f"Seeds  samples {samples['seed']}  fits {samples['fit_seed']}")
    print(
        f"Events  training {samples['training']:,}  validation {samples['validation']:,}"
        f"  test {samples['test']:,}  accepted MC {samples['accepted_mc']:,}"
    )
    print(
        f"Injected  {REFERENCE.label} (reference), {SIGNAL.label}"
        f" (magnitude {samples['truth'][signal_magnitude]:.2f}, phase {samples['truth'][signal_phase]:.2f} rad)"
    )
    print("Pool      " + ", ".join(samples["candidate_waves"]))

    print(f"\n1. Penalized training fits (magnitude cutoff {samples['activity_threshold']:g})")
    print(f"{'Penalty':<7} {'Lambda':>7} {'Train Q':>12}  {'Fit status':<11} Proposed waves")
    for row in records:
        if row["stage"] == "scan":
            waves = ", ".join(row["active_waves"])
            print(
                f"{row['method']:<7} {row['strength']:>7g} {format_score(row['training_nll']):>12}"
                f"  {row['outcome']:<11} {waves}"
            )

    print("\n2. Unpenalized refits")
    print(
        f"{'Free params':>11} {'Train Q':>12} {'Validation Q':>16}"
        f" {'AIC':>12} {'BIC':>12}  {'Fit status':<11} Waves"
    )
    refits = [row for row in records if row["stage"] == "refit"]
    for row in refits:
        waves = ", ".join(row["active_waves"])
        print(
            f"{row['n_parameters']:>11} {format_score(row['training_nll']):>12}"
            f" {format_score(row['validation_nll'], 8):>16}"
            f" {format_score(row['aic']):>12} {format_score(row['bic']):>12}  {row['outcome']:<11} {waves}"
        )
    print("\nQ = -2 ln L without the penalty. Compare scores within the same sample.")

    tested = next((row for row in refits if "test_nll" in row), None)
    if tested is None:
        print("Use --test-waves with the wave labels from one row to evaluate it on the held-out sample.")
        return

    print(f"\n3. Requested fit on held-out test events (Q = {tested['test_nll']:.4f})")
    print(f"{'Wave':<7} {'Magnitude':>10} {'Phase [rad]':>13}")
    for wave in tested["active_waves"]:
        magnitude = tested["parameters"].get(f"{wave}_magnitude", 1.0)
        phase = tested["parameters"].get(f"{wave}_phase")
        phase_text = f"{phase:.6f}" if phase is not None else "0 (fixed)"
        if magnitude == 0.0:
            phase_text = "undefined"
        print(f"{wave:<7} {magnitude:>10.6f} {phase_text:>13}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=73, help="base random seed")
    parser.add_argument("--sample-scale", type=int, default=1, help="multiply data and MC event counts")
    parser.add_argument(
        "--criterion", choices=("validation", "aic", "bic"),
        help="sort the refit table by this score (default: scan order)",
    )
    parser.add_argument(
        "--test-waves", nargs="+", metavar="WAVE",
        help="evaluate one refit on the held-out sample, e.g. --test-waves S+0+ D+2+",
    )
    parser.add_argument(
        "--magnitude-cutoff", type=float, default=MAGNITUDE_CUTOFF,
        help="minimum relative magnitude for proposing a wave (default: %(default)g)",
    )
    parser.add_argument("--json", action="store_true", help="write the fit records as JSON lines")
    args = parser.parse_args()
    if not 0 <= args.seed < 2**64 - 4:
        parser.error("--seed must be a nonnegative integer with room for four more unsigned 64-bit seeds")
    if args.sample_scale <= 0:
        parser.error("--sample-scale must be a positive integer")
    if not isfinite(args.magnitude_cutoff) or args.magnitude_cutoff < 0:
        parser.error("--magnitude-cutoff must be finite and nonnegative")
    try:
        records = run(
            args.seed, sample_scale=args.sample_scale, magnitude_cutoff=args.magnitude_cutoff,
            criterion=args.criterion, test_waves=args.test_waves,
        )
    except ValueError as error:
        parser.error(str(error))
    if args.json:
        for record in records:
            print(json.dumps(record, allow_nan=False))
    else:
        print_report(records)


if __name__ == "__main__":
    main()
