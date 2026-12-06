"""ReactionFilter parsing and native laddu analysis channels."""

from __future__ import annotations

from typing import TYPE_CHECKING

import laddu
import numpy as np
import pytest
from gluex import Particle
from gluex.channels import Reaction

if TYPE_CHECKING:
    from pathlib import Path


def test_config_selection_uses_reaction_labels(tmp_path: Path) -> None:
    text = """
        PLUGINS ReactionFilter
        Reaction7 1_14__14_16_16
        Reaction7:Name ksks
        Reaction7:Flags B4_M16
        -PReaction12=1_14__14_8_9 # different reaction
    """
    path = tmp_path / 'launch.conf'
    path.write_text(text)
    with pytest.raises(ValueError, match=r'Reaction7 \(ksks\), Reaction12'):
        Reaction(path=path)
    with pytest.raises(ValueError, match='Reaction1 is absent'):
        Reaction(text, reaction=1)
    with pytest.raises(TypeError, match='exactly one'):
        Reaction(text, path=path)
    with pytest.raises(TypeError, match='exactly one'):
        Reaction()

    assert Reaction(text=text, reaction=7).source == text
    reaction = Reaction(path=str(path), reaction=7)
    assert reaction.number == 7
    assert reaction.name == 'ksks'
    assert reaction.flags == 'B4_M16'
    assert reaction.source_path == path
    assert reaction.source == text
    assert [slot.name for slot in reaction.slots] == [
        'beam',
        'target',
        'proton',
        'k_short_1',
        'k_short_2',
        'pi_minus_1',
        'pi_plus_1',
        'pi_minus_2',
        'pi_plus_2',
    ]
    assert [step.parent for step in reaction.steps] == [None, 'k_short_1', 'k_short_2']
    assert all(step.default_decay for step in reaction.steps[1:])
    assert reaction.slots[4].position == (0, 2)
    channel = reaction.to_laddu()
    assert isinstance(channel, laddu.Channel)
    assert channel.name == 'ksks'
    assert channel.vertex('decay_k_short_2').outgoing == ['pi_minus_2', 'pi_plus_2']


def test_explicit_decay_rows_are_consumed_in_parameter_order() -> None:
    reaction = Reaction(
        """
        Reaction1 1_14__14_7_7_7
        Reaction1:Decay2 7__1_1
        Reaction1:Decay10 7__2_3_1
        """
    )
    a, b, c = reaction.steps[1:]
    assert a.parent == 'pi0_1'
    assert a.products == ['positron', 'electron', 'photon_1']
    assert b.parent == 'pi0_2'
    assert b.products == ['photon_2', 'photon_3']
    assert c.parent == 'pi0_3'
    assert c.default_decay
    with pytest.raises(ValueError, match='line 2: unused decay'):
        Reaction('Reaction1 1_14__14_8_9\nReaction1:Decay1 7__1_1')


def test_default_expansion_handles_nested_three_body_decays() -> None:
    assert Particle.from_geant3(9999) is None
    assert Particle.from_geant3(16) == Particle.KShort
    reaction = Reaction(f'1_14__14_{Particle.Omega.to_geant3()}')
    assert reaction.steps[1].products == ['pi_minus', 'pi_plus', 'pi0']
    assert reaction.steps[2].products == ['photon_1', 'photon_2']
    assert reaction.to_laddu().vertex_names == ['production', 'decay_omega', 'decay_pi0']


def test_nested_inclusive_momentum_and_explicit_target() -> None:
    reaction = Reaction('Reaction1 1_14__14_7\nReaction1:Decay1 7__1_m0')
    channel = reaction.to_laddu(bindings={'target': laddu.Vec4(1.0, 0.0, 0.0, 0.0), 'beam': 'measured_beam'})
    assert reaction.slots[-1].position is None
    assert reaction.slots[-1].particle is None
    data = laddu.Dataset.from_arrays(
        p4s={
            'measured_beam': np.array([[3.0, 0.0, 0.0, 3.0]]),
            'proton': np.array([[1.25, 0.0, 0.0, 0.0]]),
            'photon': np.array([[0.75, 0.75, 0.0, 0.0]]),
        },
        scalars={},
    )
    assert data.evaluate(channel.s('missing'), real=True)[0] == pytest.approx(2.0**2 - 0.75**2 - 3.0**2)


def test_missing_species_and_invalid_bindings() -> None:
    reaction = Reaction('1_14__m7_14')
    assert reaction.steps[0].products == ['proton', 'pi0']
    assert reaction.slots[-1].particle == Particle.Pi0
    assert reaction.slots[-1].position == (0, 1)
    assert reaction.slots[-1].missing
    with pytest.raises(ValueError, match='unknown momentum binding'):
        reaction.to_laddu(bindings={'typo': 'beam'})
    with pytest.raises(ValueError, match='only one missing'):
        Reaction('1_14__14_m7_m0')
    underdetermined = Reaction('Reaction1 1_14__14_7_m0\nReaction1:Decay1 7__1_m0')
    with pytest.raises(ValueError, match=r'vertex `production`, edge'):
        underdetermined.to_laddu()
    underdetermined.to_laddu(bindings={'pi0': 'fitted_pi0'})
