"""Prepare photoproduction fits for PAWIAN's gammapReactionApp."""

from __future__ import annotations

import re
import shlex
from collections import Counter
from contextlib import ExitStack
from dataclasses import dataclass, field
from enum import Enum
from math import isfinite
from pathlib import Path
from typing import TYPE_CHECKING, Literal

import laddu as ld

from . import Particle, io

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from laddu.io import WriteResult

    from .channels import Reaction
    from .pwa import TwoPseudoscalarWave

__all__ = ['Client', 'EventLayout', 'Job', 'LocalMode', 'PawianConfig', 'Production', 'RenderedConfig', 'Server', 'ServerMode']

_PSEUDOSCALARS = {
    111: 'pion0', 211: 'pion+', -211: 'pion-',
    221: 'eta', 310: 'Kshort', 311: 'K0', -311: 'K0bar', 321: 'K+', -321: 'K-', 331: 'etaprime',
}
_TOKEN = re.compile(r"[a-zA-Z0-9_()+.'-]+")
_MAX_PORT = 65_535
_MAX_MC_RATIO = 32_767
_MAX_NATIVE_EVENT_COUNT = 2_147_483_647
_PHOTON = Particle.Gamma.to_pdg()
_PROTON = Particle.Proton.to_pdg()
_TWO_BODY = 2


@dataclass(frozen=True, kw_only=True)
class EventLayout:
    """Shared ASCII layout of data and accepted MC, with per-file weights."""

    final_state: Sequence[str] | None = None
    polarization: bool = False
    data_weights: bool = False
    mc_weights: bool = False
    order: Literal['px_py_pz_e', 'e_px_py_pz'] = 'px_py_pz_e'
    unit: Literal['GeV', 'MeV'] = 'GeV'

    def __post_init__(self) -> None:
        if self.final_state is not None:
            if isinstance(self.final_state, str):
                msg = 'final_state must be a sequence of reaction slot names'
                raise TypeError(msg)
            object.__setattr__(self, 'final_state', tuple(self.final_state))
        if self.order not in {'px_py_pz_e', 'e_px_py_pz'} or self.unit not in {'GeV', 'MeV'}:
            msg = 'invalid PAWIAN event order or unit'
            raise ValueError(msg)


@dataclass(frozen=True)
class Production:
    """A produced resonance from the PAWIAN particle table and its active waves."""

    resonance: str
    daughters: Sequence[str] = field(kw_only=True)
    waves: Sequence[TwoPseudoscalarWave] = field(kw_only=True)
    recoil: str = field(default='proton', kw_only=True)

    def __post_init__(self) -> None:
        if not _TOKEN.fullmatch(self.resonance):
            msg = 'resonance must be a PAWIAN particle-table name'
            raise ValueError(msg)
        object.__setattr__(self, 'daughters', tuple(self.daughters))
        object.__setattr__(self, 'waves', tuple(self.waves))
        if not self.waves or len(set(self.waves)) != len(self.waves):
            msg = 'supply at least one distinct wave per production'
            raise ValueError(msg)
        if len({wave.l.value for wave in self.waves}) != 1:
            msg = 'all waves of a resonance must have the same orbital angular momentum'
            raise ValueError(msg)


class ServerMode(Enum):
    """Optimization modes provided by the PAWIAN photoproduction server."""

    FIT = 'server'
    NUMERICAL_GRADIENT = 'serverGradientNum'
    EVOLUTION = 'evoserver'


@dataclass(frozen=True, kw_only=True)
class Server:
    """A PAWIAN fit server and the number of workers it waits for."""

    clients: int
    port: int = 22222
    mode: ServerMode = ServerMode.FIT

    def __post_init__(self) -> None:
        if self.clients < 1 or not 1 <= self.port <= _MAX_PORT:
            msg = f'server needs a positive client count and a port from 1 to {_MAX_PORT}'
            raise ValueError(msg)


@dataclass(frozen=True)
class Client:
    """A worker for a running PAWIAN server."""

    host: str
    port: int = field(default=22222, kw_only=True)

    def __post_init__(self) -> None:
        if not self.host or any(c.isspace() or c == '\0' for c in self.host) or not 1 <= self.port <= _MAX_PORT:
            msg = f'client needs a host and a port from 1 to {_MAX_PORT}'
            raise ValueError(msg)


class LocalMode(Enum):
    """Native modes that run in a single process."""

    FIT = 'pwa'
    EVOLUTION = 'evo'
    DEFAULT_PARAMETERS = 'dumpDefaultParams'


@dataclass(frozen=True)
class Job:
    """Paths written for a fit, with native commands and POSIX launch scripts."""

    config: Path
    parameters: Path

    def check_parameter_names(self, native_defaults: str | Path) -> None:
        """Check the parameter names and order against PAWIAN's default parameter dump."""
        with self.parameters.open(encoding='utf-8') as start, Path(native_defaults).open(encoding='utf-8') as native:
            expected = [fields[0] for line in start if (fields := line.split())]
            actual = [fields[0] for line in native if (fields := line.split())]
        for index, (wanted, found) in enumerate(zip(expected, actual, strict=False), start=1):
            if wanted != found:
                msg = f'PAWIAN parameter {index}: generated {wanted!r}, native {found!r}'
                raise ValueError(msg)
        if len(expected) != len(actual):
            msg = f'generated {len(expected)} PAWIAN parameters, native dump contains {len(actual)}'
            raise ValueError(msg)

    def command(
        self, mode: LocalMode | Server | Client = LocalMode.FIT, *,
        executable: str | Path = 'gammapReactionApp', name: str = '',
    ) -> list[str]:
        """Return argv suitable for subprocess.run. PAWIAN uses the caller's working directory."""
        if name and not re.fullmatch(r'[A-Za-z0-9_.-]+', name):
            msg = 'name must be a filename suffix'
            raise ValueError(msg)
        args = [str(executable), '-c', str(self.config), '--mode']
        if isinstance(mode, Server):
            args += [mode.mode.value, '--serverPort', str(mode.port), '--noOfClients', str(mode.clients)]
        elif isinstance(mode, Client):
            args += ['client', '--serverAddress', mode.host, '--serverPort', str(mode.port)]
        else:
            args.append(mode.value)
        if name:
            args += ['--name', name]
        return args

    def write_script(
        self, path: str | Path, mode: LocalMode | Server | Client = LocalMode.FIT, *,
        executable: str | Path = 'gammapReactionApp', name: str = '',
    ) -> Path:
        """Write an executable launcher that inherits the caller's PAWIAN environment."""
        path = Path(path)
        if path.resolve() in {self.config, self.parameters}:
            msg = 'launcher path conflicts with a PAWIAN input'
            raise ValueError(msg)
        command = self.command(mode, executable=executable, name=name)
        with path.open('x', encoding='utf-8') as script:
            script.write(f'#!/bin/sh\nexec {shlex.join(command)}\n')
        path.chmod(0o755)
        return path


@dataclass(frozen=True)
class RenderedConfig:
    """Native config and starting-parameter text, ready to inspect or write."""

    config: str
    parameters: str


def _native_path(path: str | Path) -> Path:
    result = Path(path).resolve()
    if any(character in '#\n\r\0' for character in str(result)) or str(result).rstrip() != str(result):
        msg = f'PAWIAN config cannot represent this path: {result}'
        raise ValueError(msg)
    return result


def _wave_name(production: Production, m: int, sign: str, sector: int) -> str:
    spin = production.waves[0].l.value
    return f'Reflectivity_{production.resonance}_J{spin}_M{m}_R{sign}_K{sector}'


def _active_waves(production: Production) -> set[tuple[int, str]]:
    return {
        (wave.m.doubled // 2, '+' if wave.reflectivity == ld.Parity.POSITIVE else '-')
        for wave in production.waves
    }


@dataclass(frozen=True)
class PawianConfig:
    """
    A single gamma-proton fit in PAWIAN's reflectivity formalism.

    The current renderer supports canonical decays to two pseudoscalars and a
    common proton recoil. Supply the nominal +z photon energy in GeV.
    """

    reaction: Reaction
    productions: Sequence[Production]
    data: str | Path = field(kw_only=True)
    accepted_mc: str | Path = field(kw_only=True)
    beam_energy: float = field(kw_only=True)
    layout: EventLayout = field(default_factory=EventLayout, kw_only=True)
    mass_range: tuple[float, float] | None = field(default=None, kw_only=True)
    mc_to_data_ratio: int = field(default=1000, kw_only=True)
    max_data_events: int = field(default=1_000_000, kw_only=True)
    _aliases: tuple[tuple[str, str], ...] = field(init=False, repr=False)
    _names: tuple[str, ...] = field(init=False, repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(self, 'data', _native_path(self.data))
        object.__setattr__(self, 'accepted_mc', _native_path(self.accepted_mc))
        object.__setattr__(self, 'productions', tuple(self.productions))
        if not isfinite(self.beam_energy) or self.beam_energy <= 0.0:
            msg = 'beam_energy must be finite and positive'
            raise ValueError(msg)
        if not 1 <= self.mc_to_data_ratio <= _MAX_MC_RATIO:
            msg = f'mc_to_data_ratio must be between 1 and {_MAX_MC_RATIO}'
            raise ValueError(msg)
        if not 1 <= self.max_data_events * self.mc_to_data_ratio <= _MAX_NATIVE_EVENT_COUNT:
            msg = 'max_data_events times mc_to_data_ratio must fit a positive PAWIAN integer'
            raise ValueError(msg)
        if self.data == self.accepted_mc and self.layout.data_weights != self.layout.mc_weights:
            msg = 'a shared data and accepted MC path must have the same weight layout'
            raise ValueError(msg)
        if self.mass_range is not None:
            low, high = self.mass_range
            if not 0 <= low < high or not isfinite(high):
                msg = 'mass_range must contain increasing finite bounds in GeV'
                raise ValueError(msg)
        aliases, names = self._validate_topology()
        object.__setattr__(self, '_aliases', aliases)
        object.__setattr__(self, '_names', names)

    def _validate_topology(self) -> tuple[tuple[tuple[str, str], ...], tuple[str, ...]]:
        particle_ids = {
            slot.name: slot.particle.to_pdg()
            for slot in self.reaction.slots if not slot.missing and slot.particle is not None
        }
        if particle_ids.get('beam') != _PHOTON or particle_ids.get('target') != _PROTON:
            msg = 'the PAWIAN photoproduction renderer needs a photon and a proton target'
            raise ValueError(msg)
        if not self.productions or len({p.resonance for p in self.productions}) != len(self.productions):
            msg = 'supply at least one production, with a distinct resonance name for each'
            raise ValueError(msg)
        first = self.productions[0]
        frontier = set(self.reaction.steps[0].products)
        decays = {step.parent: set(step.products) for step in self.reaction.steps if step.parent is not None}
        expected = {first.recoil, *first.daughters}
        names = tuple(self.layout.final_state) if self.layout.final_state is not None else (first.recoil, *first.daughters)
        if len(names) != len(expected) or set(names) != expected:
            msg = 'event layout must contain the common recoil and each daughter exactly once'
            raise ValueError(msg)
        while frontier - expected:
            slot = next(iter(frontier - expected))
            if slot not in decays:
                msg = 'event layout must represent a complete final state of the GlueX reaction'
                raise ValueError(msg)
            frontier.remove(slot)
            frontier.update(decays[slot])
        if (
            frontier != expected or len(first.daughters) != _TWO_BODY or len(expected) != _TWO_BODY + 1
            or particle_ids.get(first.recoil) != _PROTON
            or any(particle_ids.get(slot) not in _PSEUDOSCALARS for slot in first.daughters)
        ):
            msg = 'this PAWIAN renderer supports a proton recoil and two pseudoscalar daughters'
            raise ValueError(msg)
        identical = particle_ids[first.daughters[0]] == particle_ids[first.daughters[1]]
        for production in self.productions:
            if (
                production.recoil != first.recoil or set(production.daughters) != set(first.daughters)
                or len(production.daughters) != _TWO_BODY
            ):
                msg = 'all productions must use the same recoil and two daughter slots'
                raise ValueError(msg)
            if identical and production.waves[0].l.value % 2:
                msg = 'identical pseudoscalars require even orbital angular momentum'
                raise ValueError(msg)
        bases = ['proton' if slot == first.recoil else _PSEUDOSCALARS[particle_ids[slot]] for slot in names]
        counts, occurrences = Counter(bases), Counter[str]()
        aliases = []
        for base in bases:
            occurrences[base] += 1
            alias = f'{base}{occurrences[base]}' if counts[base] > 1 else base
            aliases.append((base, alias))
        return tuple(aliases), names

    @property
    def final_state(self) -> tuple[str, ...]:
        """Ordered laddu p4 columns written to the ASCII event files."""
        return self._names

    def write_data(self, dataset: ld.Dataset) -> WriteResult:
        """Write observed events using this job's declared layout."""
        return self._write_events(dataset, self.data, weights=self.layout.data_weights)

    def write_accepted_mc(self, dataset: ld.Dataset) -> WriteResult:
        """Write accepted simulation using this job's declared layout."""
        return self._write_events(dataset, self.accepted_mc, weights=self.layout.mc_weights)

    def _write_events(self, dataset: ld.Dataset, path: str | Path, *, weights: bool) -> WriteResult:
        return io.write_pawian(
            dataset, path, final_state_names=self.final_state,
            weights=weights, polarization=self.layout.polarization, order=self.layout.order,
            unit=self.layout.unit, output='single',
        )

    def render(self, *, parameter_file: str | Path) -> RenderedConfig:
        """Render the fit config and complete starting parameters without writing files."""
        parameter_file = _native_path(parameter_file)
        beam = self.beam_energy
        target = Particle.Proton.particle_mass()
        order = 'Px Py Pz E' if self.layout.order == 'px_py_pz_e' else 'E Px Py Pz'
        aliases = dict(zip(self.final_state, (alias for _, alias in self._aliases), strict=True))
        lines = [
            'noOfThreads = 1', 'errLogMode = warning', f'datFile = {self.data}', f'mcFile = {self.accepted_mc}',
            f'unitInFile = {self.layout.unit.upper()}', f'orderInFile = {order}',
            f'initial4Vec = {beam + target:.17g} 0 0 {beam:.17g}', f'projectile4Vec = {beam:.17g} 0 0 {beam:.17g}',
            f'noOfDataEvents = {self.max_data_events}', f'ratioMcToData = {self.mc_to_data_ratio}',
            f'useDataEventWeight = {str(self.layout.data_weights).lower()}',
            f'useMCEventWeight = {str(self.layout.mc_weights).lower()}', f'paramFile = {parameter_file}',
            'mode = pwa', 'verbose = false', 'productionFormalism = Reflectivity',
            f'usePolarization = {str(self.layout.polarization).lower()}',
            'pdgTableFile = /Particle/pdtNew.table', 'cacheAmps = true', 'fixPrimaryChannelScaling = false',
            f'lmax = {max(3, *(p.waves[0].l.value for p in self.productions))}',
        ]
        lines.extend(f'cloneParticle = {base} {alias}' for base, alias in self._aliases if base != alias)
        lines.extend(f'finalStateParticle = {name}' for name in aliases.values())
        for production in self.productions:
            lines.append(f'production = {production.resonance} {aliases[production.recoil]}')
            daughters = ' '.join(aliases[slot] for slot in production.daughters)
            lines.append(f'decay = Cano {production.resonance} To {daughters}')
        if self.mass_range is not None:
            low, high = self.mass_range
            daughters = ' '.join(aliases[slot] for slot in self.productions[0].daughters)
            lines.append(f'massRangeCuts = {low:.17g} {high:.17g} {daughters}')
        parameters, fixes = self._parameters(aliases)
        lines.extend(f'mnParFix = {name}' for name in fixes)
        return RenderedConfig('\n'.join(lines) + '\n', '\n'.join(parameters) + '\n')

    def _parameters(self, aliases: Mapping[str, str]) -> tuple[list[str], list[str]]:
        rows, fixed = [], []
        phases = set()
        for production in self.productions:
            active = _active_waves(production)
            spin = production.waves[0].l.value
            for m in range(-spin, spin + 1):
                for sign in ('-', '+'):
                    for sector in (0, 1):
                        name = _wave_name(production, m, sign, sector)
                        if sector == 0 and (m, sign) in active:
                            rows.append(f'{name}Mag\t{1 if not phases else 0.5}\t{0.1 if phases else 0}')
                            if not phases:
                                fixed.append(f'{name}Mag')
                            phase_step = 0.2 if sign in phases else 0
                            rows.append(f'{name}Phi\t0\t{phase_step}')
                            if not phase_step:
                                fixed.append(f'{name}Phi')
                            phases.add(sign)
                        else:
                            rows.extend((f'{name}Mag\t0\t0', f'{name}Phi\t0\t0'))
                            fixed.extend((f'{name}Mag', f'{name}Phi'))
            daughters = '_'.join(aliases[slot] for slot in production.daughters)
            decay = f'L{spin}S0_{production.resonance}To{daughters}'
            rows.extend((f'{decay}Mag\t1\t0', f'{decay}Phi\t0\t0'))
            fixed.extend((f'{decay}Mag', f'{decay}Phi'))
        state = ''.join(aliases.values())
        rows.append(f'channelType4{state}Scaling\t1\t0.01\t0\t20')
        return rows, fixed

    def write(self, directory: str | Path) -> Job:
        """Create a config and starting parameters alongside any existing event files."""
        directory = _native_path(directory)
        job = Job(directory / 'fit.cfg', directory / 'start.dat')
        if {job.config, job.parameters} & {self.data, self.accepted_mc}:
            msg = 'job output paths conflict with PAWIAN event inputs'
            raise ValueError(msg)
        result = self.render(parameter_file=job.parameters)
        directory.mkdir(parents=True, exist_ok=True)
        with ExitStack() as cleanup:
            for path, text in ((job.parameters, result.parameters), (job.config, result.config)):
                with path.open('x', encoding='utf-8') as output:
                    cleanup.callback(path.unlink, missing_ok=True)
                    output.write(text)
            cleanup.pop_all()
        return job
