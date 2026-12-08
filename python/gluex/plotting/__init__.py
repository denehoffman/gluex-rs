"""GlueX diagnostic plots and optional publication styling."""

from __future__ import annotations

from importlib.resources import as_file, files
from math import isfinite
from typing import TYPE_CHECKING, Literal

from ..gluex._plotting import plot_kinfit_quality, plot_mass_combinations
from ._cut_flow import plot_cut_flow

if TYPE_CHECKING:
    from matplotlib.axes import Axes
    from matplotlib.transforms import Bbox

__all__ = ["add_preliminary_logo", "plot_cut_flow", "plot_kinfit_quality", "plot_mass_combinations"]

_LogoLocation = Literal["best", "upper right", "upper left", "lower right", "lower left"]
_LOGO_MARGIN = 0.035


def _overlap_area(first: Bbox, second: Bbox) -> float:
    width = min(first.x1, second.x1) - max(first.x0, second.x0)
    height = min(first.y1, second.y1) - max(first.y0, second.y0)
    return max(0.0, width) * max(0.0, height)


def add_preliminary_logo(
    ax: Axes,
    *,
    loc: _LogoLocation = "best",
    width: float = 0.22,
    white_background: bool = False,
) -> Axes:
    """
    Place the GlueX Preliminary logo inside an axes and return its inset axes.

    The default tries the upper-right corner first and avoids an existing
    legend when another corner has more room. Set `loc` to choose a corner
    explicitly. `width` is a fraction of the parent axes width.
    """
    from matplotlib.image import imread  # noqa: PLC0415 - Keep plotting dependencies optional.
    from matplotlib.transforms import Bbox  # noqa: PLC0415 - Keep plotting dependencies optional.

    if not isfinite(width) or not 0 < width <= 1:
        message = "width must be a finite fraction in (0, 1]"
        raise ValueError(message)
    with as_file(files(__name__).joinpath("gluex-preliminary.png")) as asset:
        artwork = imread(asset)
    if white_background:
        alpha = artwork[..., 3:]
        artwork = alpha * artwork[..., :3] + (1.0 - alpha)

    parent = ax.get_window_extent()
    aspect = (parent.width / parent.height) * (artwork.shape[0] / artwork.shape[1])
    maximum = 1.0 - 2.0 * _LOGO_MARGIN
    width = min(width, maximum, maximum / aspect)
    height = width * aspect
    left, right = _LOGO_MARGIN, 1.0 - _LOGO_MARGIN - width
    bottom, top = _LOGO_MARGIN, 1.0 - _LOGO_MARGIN - height
    corners = {
        "upper right": Bbox.from_bounds(right, top, width, height),
        "upper left": Bbox.from_bounds(left, top, width, height),
        "lower right": Bbox.from_bounds(right, bottom, width, height),
        "lower left": Bbox.from_bounds(left, bottom, width, height),
    }
    if loc == "best":
        legend = ax.get_legend()
        if legend is None or not legend.get_visible():
            bounds = corners["upper right"]
        else:
            occupied = legend.get_window_extent().transformed(ax.transAxes.inverted())
            bounds = min(corners.values(), key=lambda corner: _overlap_area(corner, occupied))
    elif loc in corners:
        bounds = corners[loc]
    else:
        message = "loc must be 'best', 'upper right', 'upper left', 'lower right', or 'lower left'"
        raise ValueError(message)

    inset = ax.inset_axes(bounds.bounds, zorder=6)
    inset.imshow(artwork, interpolation="antialiased")
    inset.set_axis_off()
    inset.set_in_layout(False)
    return inset
