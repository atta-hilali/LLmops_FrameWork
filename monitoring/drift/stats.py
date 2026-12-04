"""The two drift measures: PSI and Jensen-Shannon distance."""

from __future__ import annotations

import numpy as np
import pandas as pd

# Used in place of 0, whose logarithm is infinite. This is the usual value for PSI.
_SMALLEST_SHARE = 1e-4
_MISSING = "(missing)"


def _shares(reference: pd.Series, current: pd.Series) -> tuple[np.ndarray, np.ndarray]:
    """Return the share of each category in both samples, in the same order."""
    ref = reference.value_counts(normalize=True)
    cur = current.value_counts(normalize=True)
    labels = ref.index.union(cur.index)
    return (
        ref.reindex(labels, fill_value=0.0).to_numpy(dtype=float),
        cur.reindex(labels, fill_value=0.0).to_numpy(dtype=float),
    )


def _to_bins(reference: pd.Series, current: pd.Series, bins: int) -> tuple[pd.Series, pd.Series]:
    """Replace numbers with the number of their bin.

    The bins come from the reference only, and each has about the same number of
    its values. The first and last bins are open, so new extreme values count.
    """
    edges = np.unique(np.quantile(reference.dropna(), np.linspace(0, 1, bins + 1)[1:-1]))

    def assign(values: pd.Series) -> pd.Series:
        numbers = pd.Series(
            np.searchsorted(edges, values.to_numpy(dtype=float), side="left"), index=values.index
        )
        return numbers.astype(str).where(values.notna().to_numpy(), _MISSING)

    return assign(reference), assign(current)


def psi(reference: pd.Series, current: pd.Series, bins: int = 10) -> float:
    """Return the Population Stability Index. 0 means there is no change.

    Numbers with many different values are grouped into bins. Other values are
    compared as categories. Missing values are their own category.
    """
    if reference.empty or current.empty:
        raise ValueError("PSI needs values in both samples")
    numeric = pd.api.types.is_numeric_dtype(reference) and reference.notna().any()
    if numeric and reference.nunique() > bins:
        reference, current = _to_bins(reference, current, bins)
    else:
        reference = reference.astype(object).where(reference.notna(), _MISSING).astype(str)
        current = current.astype(object).where(current.notna(), _MISSING).astype(str)
    ref, cur = _shares(reference, current)
    ref, cur = np.maximum(ref, _SMALLEST_SHARE), np.maximum(cur, _SMALLEST_SHARE)
    return float(np.sum((cur - ref) * np.log(cur / ref)))


def js_distance(reference: pd.Series, current: pd.Series) -> float:
    """Return the Jensen-Shannon distance between two lists of categories.

    It uses base 2 logarithms, so it goes from 0 (the same) to 1 (nothing in common).
    """
    if reference.empty or current.empty:
        raise ValueError("the Jensen-Shannon distance needs values in both samples")
    ref, cur = _shares(reference.astype(str), current.astype(str))
    middle = (ref + cur) / 2

    def divergence(shares: np.ndarray) -> float:
        used = shares > 0
        return float(np.sum(shares[used] * np.log2(shares[used] / middle[used])))

    return float(np.sqrt(max(0.0, (divergence(ref) + divergence(cur)) / 2)))
