from datetime import datetime, timedelta

import numpy as np
import pytest

np_index_exp_params = [
    np.index_exp[:],
    np.index_exp[...],
    np.index_exp[0],
    np.index_exp[1],
    np.index_exp[-1],
    np.index_exp[-2],
    np.index_exp[0, :],
    np.index_exp[1, :],
    np.index_exp[-1, :],
    np.index_exp[-2, :],
    np.index_exp[0, ...],
    np.index_exp[1, ...],
    np.index_exp[-1, ...],
    np.index_exp[-2, ...],
    np.index_exp[0, 0],
    np.index_exp[1, 0],
    np.index_exp[-1, 0],
    np.index_exp[-2, 0],
    np.index_exp[0, 1],
    np.index_exp[1, 1],
    np.index_exp[-1, 1],
    np.index_exp[-2, 1],
    np.index_exp[0, -1],
    np.index_exp[1, -1],
    np.index_exp[-1, -1],
    np.index_exp[-2, -1],
    np.index_exp[0, -2],
    np.index_exp[1, -2],
    np.index_exp[-1, -2],
    np.index_exp[-2, -2],
    np.index_exp[0, 0, :],
    np.index_exp[1, 0, :],
    np.index_exp[-1, 0, :],
    np.index_exp[-2, 0, :],
    np.index_exp[0, 1, :],
    np.index_exp[1, 1, :],
    np.index_exp[-1, 1, :],
    np.index_exp[-2, 1, :],
    np.index_exp[0, -1, :],
    np.index_exp[1, -1, :],
    np.index_exp[-1, -1, :],
    np.index_exp[-2, -1, :],
    np.index_exp[0, -2, :],
    np.index_exp[1, -2, :],
    np.index_exp[-1, -2, :],
    np.index_exp[-2, -2, :],
    np.index_exp[0, 0, ...],
    np.index_exp[1, 0, ...],
    np.index_exp[-1, 0, ...],
    np.index_exp[-2, 0, ...],
    np.index_exp[0, 1, ...],
    np.index_exp[1, 1, ...],
    np.index_exp[-1, 1, ...],
    np.index_exp[-2, 1, ...],
    np.index_exp[0, -1, ...],
    np.index_exp[1, -1, ...],
    np.index_exp[-1, -1, ...],
    np.index_exp[-2, -1, ...],
    np.index_exp[0, -2, ...],
    np.index_exp[1, -2, ...],
    np.index_exp[-1, -2, ...],
    np.index_exp[-2, -2, ...],
    np.index_exp[0, 0, 0],
    np.index_exp[1, 0, 0],
    np.index_exp[-1, 0, 0],
    np.index_exp[-2, 0, 0],
    np.index_exp[0, 1, 0],
    np.index_exp[1, 1, 0],
    np.index_exp[-1, 1, 0],
    np.index_exp[-2, 1, 0],
    np.index_exp[0, -1, 0],
    np.index_exp[1, -1, 0],
    np.index_exp[-1, -1, 0],
    np.index_exp[-2, -1, 0],
    np.index_exp[0, -2, 0],
    np.index_exp[1, -2, 0],
    np.index_exp[-1, -2, 0],
    np.index_exp[-2, -2, 0],
    np.index_exp[0, 0, 1],
    np.index_exp[1, 0, 1],
    np.index_exp[-1, 0, 1],
    np.index_exp[-2, 0, 1],
    np.index_exp[0, 1, 1],
    np.index_exp[1, 1, 1],
    np.index_exp[-1, 1, 1],
    np.index_exp[-2, 1, 1],
    np.index_exp[0, -1, 1],
    np.index_exp[1, -1, 1],
    np.index_exp[-1, -1, 1],
    np.index_exp[-2, -1, 1],
    np.index_exp[0, -2, 1],
    np.index_exp[1, -2, 1],
    np.index_exp[-1, -2, 1],
    np.index_exp[-2, -2, 1],
    np.index_exp[0, 0, -1],
    np.index_exp[1, 0, -1],
    np.index_exp[-1, 0, -1],
    np.index_exp[-2, 0, -1],
    np.index_exp[0, 1, -1],
    np.index_exp[1, 1, -1],
    np.index_exp[-1, 1, -1],
    np.index_exp[-2, 1, -1],
    np.index_exp[0, -1, -1],
    np.index_exp[1, -1, -1],
    np.index_exp[-1, -1, -1],
    np.index_exp[-2, -1, -1],
    np.index_exp[0, -2, -1],
    np.index_exp[1, -2, -1],
    np.index_exp[-1, -2, -1],
    np.index_exp[-2, -2, -1],
    np.index_exp[0, 0, -2],
    np.index_exp[1, 0, -2],
    np.index_exp[-1, 0, -2],
    np.index_exp[-2, 0, -2],
    np.index_exp[0, 1, -2],
    np.index_exp[1, 1, -2],
    np.index_exp[-1, 1, -2],
    np.index_exp[-2, 1, -2],
    np.index_exp[0, -1, -2],
    np.index_exp[1, -1, -2],
    np.index_exp[-1, -1, -2],
    np.index_exp[-2, -1, -2],
    np.index_exp[0, -2, -2],
    np.index_exp[1, -2, -2],
    np.index_exp[-1, -2, -2],
    np.index_exp[-2, -2, -2],
    np.index_exp[0:1, :],
    np.index_exp[1:, :],
    np.index_exp[-1:, :],
    np.index_exp[-2:, :],
    np.index_exp[0:1, ...],
    np.index_exp[1:, ...],
    np.index_exp[-1:, ...],
    np.index_exp[-2:, ...],
    np.index_exp[0:, 0:],
    np.index_exp[1:, 0:],
    np.index_exp[-1:, 0:],
    np.index_exp[-2:, 0:],
    np.index_exp[0:, 1:],
    np.index_exp[1:, 1:],
    np.index_exp[-1:, 1:],
    np.index_exp[-2:, 1:],
    np.index_exp[0:, -1:],
    np.index_exp[1:, -1:],
    np.index_exp[-1:, -1:],
    np.index_exp[-2:, -1:],
    np.index_exp[0:, -2:],
    np.index_exp[1:, -2:],
    np.index_exp[-1:, -2:],
    np.index_exp[-2:, -2:],
    np.index_exp[0:, 0:, :],
    np.index_exp[1:, 0:, :],
    np.index_exp[-1:, 0:, :],
    np.index_exp[-2:, 0:, :],
    np.index_exp[0:, 1:, :],
    np.index_exp[1:, 1:, :],
    np.index_exp[-1:, 1:, :],
    np.index_exp[-2:, 1:, :],
    np.index_exp[0:, -1:, :],
    np.index_exp[1:, -1:, :],
    np.index_exp[-1:, -1:, :],
    np.index_exp[-2:, -1:, :],
    np.index_exp[0:, -2:, :],
    np.index_exp[1:, -2:, :],
    np.index_exp[-1:, -2:, :],
    np.index_exp[-2:, -2:, :],
    np.index_exp[0:, 0:, ...],
    np.index_exp[1:, 0:, ...],
    np.index_exp[-1:, 0:, ...],
    np.index_exp[-2:, 0:, ...],
    np.index_exp[0:, 1:, ...],
    np.index_exp[1:, 1:, ...],
    np.index_exp[-1:, 1:, ...],
    np.index_exp[-2:, 1:, ...],
    np.index_exp[0:, -1:, ...],
    np.index_exp[1:, -1:, ...],
    np.index_exp[-1:, -1:, ...],
    np.index_exp[-2:, -1:, ...],
    np.index_exp[0:, -2:, ...],
    np.index_exp[1:, -2:, ...],
    np.index_exp[-1:, -2:, ...],
    np.index_exp[-2:, -2:, ...],
    np.index_exp[0:, 0:, 0:],
    np.index_exp[1:, 0:, 0:],
    np.index_exp[-1:, 0:, 0:],
    np.index_exp[-2:, 0:, 0:],
    np.index_exp[0:, 1:, 0:],
    np.index_exp[1:, 1:, 0:],
    np.index_exp[-1:, 1:, 0:],
    np.index_exp[-2:, 1:, 0:],
    np.index_exp[0:, -1:, 0:],
    np.index_exp[1:, -1:, 0:],
    np.index_exp[-1:, -1:, 0:],
    np.index_exp[-2:, -1:, 0:],
    np.index_exp[0:, -2:, 0:],
    np.index_exp[1:, -2:, 0:],
    np.index_exp[-1:, -2:, 0:],
    np.index_exp[-2:, -2:, 0:],
    np.index_exp[0:, 0:, 1:],
    np.index_exp[1:, 0:, 1:],
    np.index_exp[-1:, 0:, 1:],
    np.index_exp[-2:, 0:, 1:],
    np.index_exp[0:, 1:, 1:],
    np.index_exp[1:, 1:, 1:],
    np.index_exp[-1:, 1:, 1:],
    np.index_exp[-2:, 1:, 1:],
    np.index_exp[0:, -1:, 1:],
    np.index_exp[1:, -1:, 1:],
    np.index_exp[-1:, -1:, 1:],
    np.index_exp[-2:, -1:, 1:],
    np.index_exp[0:, -2:, 1:],
    np.index_exp[1:, -2:, 1:],
    np.index_exp[-1:, -2:, 1:],
    np.index_exp[-2:, -2:, 1:],
    np.index_exp[0:, 0:, -1:],
    np.index_exp[1:, 0:, -1:],
    np.index_exp[-1:, 0:, -1:],
    np.index_exp[-2:, 0:, -1:],
    np.index_exp[0:, 1:, -1:],
    np.index_exp[1:, 1:, -1:],
    np.index_exp[-1:, 1:, -1:],
    np.index_exp[-2:, 1:, -1:],
    np.index_exp[0:, -1:, -1:],
    np.index_exp[1:, -1:, -1:],
    np.index_exp[-1:, -1:, -1:],
    np.index_exp[-2:, -1:, -1:],
    np.index_exp[0:, -2:, -1:],
    np.index_exp[1:, -2:, -1:],
    np.index_exp[-1:, -2:, -1:],
    np.index_exp[-2:, -2:, -1:],
    np.index_exp[0:, 0:, -2:],
    np.index_exp[1:, 0:, -2:],
    np.index_exp[-1:, 0:, -2:],
    np.index_exp[-2:, 0:, -2:],
    np.index_exp[0:, 1:, -2:],
    np.index_exp[1:, 1:, -2:],
    np.index_exp[-1:, 1:, -2:],
    np.index_exp[-2:, 1:, -2:],
    np.index_exp[0:, -1:, -2:],
    np.index_exp[1:, -1:, -2:],
    np.index_exp[-1:, -1:, -2:],
    np.index_exp[-2:, -1:, -2:],
    np.index_exp[0:, -2:, -2:],
    np.index_exp[1:, -2:, -2:],
    np.index_exp[-1:, -2:, -2:],
    np.index_exp[-2:, -2:, -2:],
    np.index_exp[:, 1],
    np.index_exp[:, 1, :],
    np.index_exp[1, :],
    np.index_exp[1, :, :],
    np.index_exp[:, :, 1],
    np.index_exp[:, 1],
    np.index_exp[0:1, 1, 1:],
    np.index_exp[1, 0:1, 1:],
    np.index_exp[0:1, 1:, 1],
    np.index_exp[1, 0:1, 1],
    np.index_exp[:3, 1, 3:],
    np.index_exp[3, 3, 3:],
]

slices = [
    slice(None, None, None),
    slice(None, 1, None),
    slice(None, -1, None),
    slice(None, -2, None),
    slice(0, 1, None),
    slice(0, -1, None),
    slice(0, -2, None),
    slice(1, -1, None),
    slice(1, -2, None),
    slice(-2, -1, None),
    slice(0, 1, 1),
    slice(0, -1, 1),
    slice(0, -2, 1),
    slice(1, -1, 1),
    slice(1, -2, 1),
    slice(-2, -1, 1),
    slice(0, 1, 1),
    slice(0, -2, 1),
    slice(1, -1, 1),
    slice(1, -2, 1),
    slice(-2, -1, 1),
]

tuples = [
    (-2,),
    (-1,),
    (1,),
    (0,),
    (1, 0),
    (-1, -1),
    (-1, -2),
    (-2, -1),
    (-2, -2),
    (-1, 1),
    (-2, 1),
    (0, -2),
    (0, -1),
    (0, 1),
    (-1, 0),
    (-2, 0),
    (0, 0),
    (1, 1),
    (1, -1),
    (1, -2),
    (0, -1, -1),
    (0, -2, -1),
    (-1, 1, -1),
    (-2, 1, -1),
    (0, -1, 1),
    (0, -2, 1),
    (-1, 1, 1),
    (-2, 1, 1),
    (0, -1, -2),
    (0, -2, -2),
    (1, -1, 1),
    (1, -2, 1),
    (-2, -2, -2),
    (1, -1, -1),
    (1, -2, -1),
    (1, -1, -2),
    (1, -2, -2),
    (0, 0, -1),
    (0, 0, -2),
    (0, 0, 1),
    (1, 0, 1),
    (1, 0, -1),
    (-1, -1, -1),
    (-1, -1, 1),
    (-1, -2, 1),
    (-2, -1, 1),
    (-2, -2, 1),
    (1, 1, -2),
    (-1, -2, -1),
    (-2, -1, -1),
    (-2, -2, -1),
    (-1, -1, -2),
    (-1, -2, -2),
    (-2, -1, -2),
    (-1, 0, 1),
    (-2, 0, 1),
    (-1, 0, -1),
    (-2, 0, -1),
    (-1, 0, -2),
    (-1, 1, -2),
    (-2, 0, -2),
    (-2, 1, -2),
    (0, 1, -1),
    (0, 1, -2),
    (0, 1, 1),
    (1, 0, -2),
    (1, 1, -1),
    (1, 1, 1),
]

ints = [0, 1, -1, -2]
misc = [...]

# an ellipsis beside indices for every axis stands for no axis at all, as in numpy
ellipsis_for_no_axis = [
    np.index_exp[..., 0, :, :],
    np.index_exp[0, ..., :, :],
    np.index_exp[0, :, ..., :],
    np.index_exp[0, :, :, ...],
    np.index_exp[0, 0, :, ...],
    np.index_exp[0, 0, ..., :],
    np.index_exp[0, ..., 0, :],
    np.index_exp[..., 0, 0, :],
    np.index_exp[:, 0, 0, ...],
    np.index_exp[0, :, 0, ...],
    np.index_exp[0, :, ..., 0],
]

valid_index_exps = misc + np_index_exp_params + slices + tuples + ints + ellipsis_for_no_axis

invalid_index_exps = [
    np.index_exp[0:0, 1],
    np.index_exp[:, 1:1:1],
    np.index_exp[True],
    np.index_exp[False],
    np.index_exp[None],
    (None,),
    (
        None,
        None,
    ),
    (
        1,
        None,
    ),
    (
        None,
        1,
    ),
    (None, None, None),
    (None, 1, None),
    (1, None, None),
    (None, None, 1),
    (1, 1, None),
    (None, 1, 1),
    (1, None, 1),
    (True,),
    (
        True,
        True,
    ),
    (
        True,
        1,
    ),
    (
        1,
        True,
    ),
    (
        True,
        True,
        True,
    ),
    (False,),
    (
        False,
        False,
    ),
    (
        False,
        1,
    ),
    (
        1,
        False,
    ),
    (
        False,
        False,
        False,
    ),
    (
        True,
        False,
        False,
    ),
    (
        True,
        True,
        False,
    ),
    (
        True,
        False,
        True,
    ),
    (
        False,
        True,
        False,
    ),
    (
        False,
        True,
        True,
    ),
    (
        False,
        True,
    ),
    (
        True,
        False,
    ),
    (False, True, 1),
    (True, False, 1),
    (
        1,
        False,
        True,
    ),
    (
        1,
        True,
        False,
    ),
    (
        False,
        1,
        True,
    ),
    (
        True,
        1,
        False,
    ),
    (
        True,
        False,
        None,
    ),
    (
        False,
        True,
        None,
    ),
    (
        1,
        False,
        None,
    ),
    (
        1,
        True,
        None,
    ),
    (
        True,
        None,
        False,
    ),
    (
        False,
        None,
        True,
    ),
    (
        True,
        None,
        1,
    ),
    (
        False,
        None,
        1,
    ),
    (
        None,
        True,
        False,
    ),
    (
        None,
        False,
        True,
    ),
    (
        None,
        1,
        False,
    ),
    (
        None,
        1,
        True,
    ),
    np.index_exp[:, :, :, :],
    np.index_exp[..., ...],
    np.index_exp[0, :, :, :],
    np.index_exp[:, 0, :, :],
    np.index_exp[:, :, 0, :],
    np.index_exp[:, :, :, 0],
    np.index_exp[0, 0, :, :],
    np.index_exp[0, :, 0, :],
    np.index_exp[0, :, :, 0],
    np.index_exp[:, 0, 0, :],
    np.index_exp[:, 0, :, 0],
    np.index_exp[:, :, 0, 0],
    np.index_exp[0, 0, 0, :],
    np.index_exp[0, 0, :, 0],
    np.index_exp[0, :, 0, 0],
    np.index_exp[:, 0, 0, 0],
    np.index_exp[1, 0, 0, 1],
    np.index_exp[-1, -1, -1, -1],
    np.index_exp[0:1, :, :, :],
    np.index_exp[1:, :, :, :],
    np.index_exp[-1:, :, :, :],
    slice(None, 0, None),
    slice(0, 0, None),
    slice(1, 0, None),
    slice(1, 1, None),
    slice(-1, 0, None),
    slice(-1, 1, None),
    slice(-1, -1, None),
    slice(-1, -2, None),
    slice(-2, 0, None),
    slice(-2, 1, None),
    slice(-2, -2, None),
    slice(0, 0, 1),
    slice(1, 0, 1),
    slice(1, 1, 1),
    slice(-1, 0, 1),
    slice(-1, 1, 1),
    slice(-1, -1, 1),
    slice(-1, -2, 1),
    slice(-2, 0, 1),
    slice(-2, 1, 1),
    slice(-2, -2, 1),
    slice(0, 0, 1),
    slice(1, 0, 1),
    slice(1, 1, 1),
    slice(-1, 0, 1),
    slice(-1, 1, 1),
    slice(-1, -1, 1),
    slice(-1, -2, 1),
    slice(-2, 0, 1),
    slice(-2, 1, 1),
    slice(-2, -2, 1),
]


# ---------------------------------------------------------------------------------------------------------------------
# Steps (D5/D6): index expressions with a step other than 1, for arrays and varrays of one to four dimensions
# ---------------------------------------------------------------------------------------------------------------------

# Shapes of the arrays of the step tests, by the number of dimensions
STEP_SHAPES: dict[int, tuple[int, ...]] = {1: (24,), 2: (12, 10), 3: (12, 10, 8), 4: (6, 5, 4, 6)}

# Grids of the varrays of the step tests: one Array, uneven Arrays along every axis (sizes that do not divide evenly
# by the steps), and an Array of one cell on the first axis (smaller than any step)
STEP_VGRIDS: dict[int, list[tuple[int, ...]]] = {
    1: [(1,), (3,), (24,)],
    2: [(1, 1), (3, 5), (12, 1)],
    3: [(1, 1, 1), (3, 5, 2), (12, 1, 1)],
    4: [(1, 1, 1, 1), (3, 5, 2, 2), (6, 1, 4, 1)],
}

# Integer steps that select at least one cell on every axis of the shape of their dimensionality;
# the result equals numpy's
STEPPED_INDEX_EXPS: dict[int, list] = {
    1: [
        np.index_exp[::2],
        np.index_exp[::3],
        np.index_exp[1::3],
        np.index_exp[::5],
        np.index_exp[::7],
        np.index_exp[::23],
        np.index_exp[::24],
        np.index_exp[2:23:4],
        np.index_exp[::-1],
        np.index_exp[::-2],
        np.index_exp[23:2:-3],
        np.index_exp[-1::-4],
        np.index_exp[-2:-20:-2],
        np.index_exp[9:1:-1],
        np.index_exp[5:6:2],
        np.index_exp[1:0:-1],
        np.index_exp[-5::2],
        np.index_exp[..., ::2],
    ],
    2: [
        np.index_exp[::2],
        np.index_exp[::-1],
        np.index_exp[::2, ::3],
        np.index_exp[::-2, ::-3],
        np.index_exp[:, ::-2],
        np.index_exp[3, ::2],
        np.index_exp[::2, 5],
        np.index_exp[1:12:2, 9:0:-2],
        np.index_exp[..., ::2],
        np.index_exp[::-1, ::-1],
        np.index_exp[::7, ::11],
        np.index_exp[11:2:-3, 1::3],
        np.index_exp[-5::2, :-1:2],
        np.index_exp[5:6:2, 1:0:-1],
    ],
    3: [
        np.index_exp[::2],
        np.index_exp[::3],
        np.index_exp[1::3],
        np.index_exp[::5],
        np.index_exp[::7],
        np.index_exp[::11],
        np.index_exp[::12],
        np.index_exp[2:11:4],
        np.index_exp[::-1],
        np.index_exp[::-2],
        np.index_exp[11:2:-3],
        np.index_exp[-1::-4],
        np.index_exp[-2:-9:-2],
        np.index_exp[9:1:-1],
        np.index_exp[::2, ::3],
        np.index_exp[::-2, ::-3],
        np.index_exp[:, ::-2, 1::3],
        np.index_exp[3, ::2],
        np.index_exp[::2, 5, ::-1],
        np.index_exp[1:12:2, 9:0:-2, ::4],
        np.index_exp[..., ::2],
        np.index_exp[::2, ..., ::-3],
        np.index_exp[::-1, ::-1, ::-1],
        np.index_exp[5:6:2],
        np.index_exp[1:0:-1],
        np.index_exp[-5::2, :-1:2, 2::2],
    ],
    4: [
        np.index_exp[::2],
        np.index_exp[::-1],
        np.index_exp[::2, ::3, ::-1, ::2],
        np.index_exp[1::3, ::-2, 1::2, ::5],
        np.index_exp[::7, ::11, ::5, ::7],
        np.index_exp[3, ::2, ::-1, 1],
        np.index_exp[::-1, 2, ::3, ::-2],
        np.index_exp[..., ::-2],
        np.index_exp[::2, ..., ::3],
        np.index_exp[-1::-2, ::-1, 3:0:-1, ::-3],
        np.index_exp[1:6:2, 4:0:-2, ::2, 5:1:-2],
        np.index_exp[5:6:2, 1:0:-1, 3:4:3, 2:1:-1],
    ],
}

# The same step on the first axis only, on every axis at once, and the three steps mixed across the axes
UNIFORM_STEPS = (3, -2, -3)


def _uniform_step_exps(ndim: int) -> list:
    """Index expressions with the steps of ``UNIFORM_STEPS`` on the first axis, on every axis and mixed across the axes.

    :param ndim: number of dimensions
    :returns: index expressions without duplicates (slices are not hashable before Python 3.12, hence the list)
    """
    exps: list = []
    for step in UNIFORM_STEPS:
        for exp in (np.index_exp[::step], (slice(None, None, step),) * ndim):
            if exp not in exps:
                exps.append(exp)
    mixed = tuple(slice(None, None, UNIFORM_STEPS[axis % len(UNIFORM_STEPS)]) for axis in range(ndim))
    if mixed not in exps:
        exps.append(mixed)
    return exps


for _ndim, _exps in STEPPED_INDEX_EXPS.items():
    _exps.extend(exp for exp in _uniform_step_exps(_ndim) if exp not in _exps)


def _duration_id(duration: timedelta) -> str:
    """Readable id of a timedelta: whole days, else whole hours, else seconds.

    :param duration: the timedelta
    :returns: id
    """
    seconds = duration.total_seconds()
    if seconds % 86400 == 0:
        return f"{int(seconds // 86400)}d"
    if seconds % 3600 == 0:
        return f"{int(seconds // 3600)}h"
    return f"{seconds:g}s"


def _item_id(item: object) -> str:
    """Readable id of one index of an expression.

    :param item: the index: a slice, an ellipsis, a number, a label, a datetime or a timedelta
    :returns: id
    """
    if isinstance(item, slice):
        bounds = [item.start, item.stop] if item.step is None else [item.start, item.stop, item.step]
        return ":".join("" if v is None else _item_id(v) for v in bounds)
    if item is Ellipsis:
        return "..."
    if isinstance(item, datetime):
        return item.isoformat()
    if isinstance(item, timedelta):
        return _duration_id(item)
    return repr(item) if isinstance(item, str) else str(item)


def exp_id(index_exp: object) -> str:
    """Readable id of an index expression, as it is written between the brackets.

    :param index_exp: index expression: a tuple of indices or a single index
    :returns: id
    """
    items = index_exp if isinstance(index_exp, tuple) else (index_exp,)
    return "[" + ",".join(_item_id(item) for item in items) + "]"


def as_params(index_exps: list) -> list:
    """Wrap index expressions into pytest params with readable ids.

    :param index_exps: index expressions
    :returns: pytest params
    """
    return [pytest.param(index_exp, id=exp_id(index_exp)) for index_exp in index_exps]


valid_index_exp_params = as_params(valid_index_exps)
invalid_index_params = as_params(invalid_index_exps)


def array_step_cases() -> list:
    """Every step expression on the array shape of its dimensionality.

    :returns: pytest params ``(shape, index_exp)``
    """
    return [
        pytest.param(shape, index_exp, id=f"{'x'.join(map(str, shape))}{exp_id(index_exp)}")
        for ndim, shape in STEP_SHAPES.items()
        for index_exp in STEPPED_INDEX_EXPS[ndim]
    ]


def varray_step_cases(every_grid: bool = True) -> list:
    """Every step expression on the grids of the varray shape of its dimensionality.

    :param every_grid: ``True`` for every grid, ``False`` for the first grid of every dimensionality only
        (for the checks that do not depend on the grid)
    :returns: pytest params ``((shape, vgrid), index_exp)``
    """
    return [
        pytest.param(
            (shape, vgrid),
            index_exp,
            id=f"{'x'.join(map(str, shape))}-grid{'x'.join(map(str, vgrid))}{exp_id(index_exp)}",
        )
        for ndim, shape in STEP_SHAPES.items()
        for vgrid in (STEP_VGRIDS[ndim] if every_grid else STEP_VGRIDS[ndim][:1])
        for index_exp in STEPPED_INDEX_EXPS[ndim]
    ]


# Steps that are not valid on any array, whatever the dimension types
invalid_step_index_exps = [
    np.index_exp[::0],
    np.index_exp[:, ::0],
    np.index_exp[::True],
    np.index_exp[::False],
    np.index_exp[:, :, ::True],
    np.index_exp[0:10:0],
]

invalid_step_index_exp_params = as_params(invalid_step_index_exps)


def deker_index_error_params(start: datetime) -> list:
    """Every place of the index conversion that refuses an expression, with the text it refuses it with.

    The array has the dimensions of the step tests: time ``t`` (24 x 1h from ``start``), scale ``y`` (10 from 90.0
    by -0.5), scale ``x`` (10 from -180.0 by 0.5) and labels ``layers`` (``a`` to ``e``).

    :param start: start of the time axis
    :returns: pytest params ``(index_exp, message)``, the id names the place
    """
    every = slice(None)
    return [
        # the conversion of a time value
        pytest.param(
            np.index_exp[timedelta(hours=1) :],
            "TimeDimension t wrong indexing: a timedelta is a step, not a position; got 1:00:00",
            id="time-timedelta-position",
        ),
        pytest.param(np.index_exp[b"x":], "TimeDimension 24 wrong value: b'x' of type <class 'bytes'>", id="time-type"),
        pytest.param(
            np.index_exp[start + timedelta(minutes=30)],
            "TimeDimension t wrong indexing: t has no index 0.1800",
            id="time-not-on-the-step",
        ),
        pytest.param(np.index_exp[start + timedelta(hours=30)], "TimeDimension t out of range: 30", id="time-range"),
        pytest.param(
            np.index_exp["zz"],
            "TimeDimension 24 wrong value: zz of type <class 'str'>; Invalid isoformat string: 'zz'",
            id="time-not-a-date",
        ),
        # the conversion of a label or a scale value
        pytest.param(np.index_exp[every, "a"], "Dimension y wrong indexing: y has no labels", id="no-labels"),
        pytest.param(
            np.index_exp[every, every, every, "z"],
            "Dimension layers wrong indexing: layers has no label z",
            id="no-such-label",
        ),
        pytest.param(
            np.index_exp[every, every, every, 1.5],
            "Dimension layers wrong indexing: layers has no scale",
            id="no-scale",
        ),
        pytest.param(
            np.index_exp[every, 89.75], "Dimension y wrong indexing: y has no index -0.25", id="not-on-the-scale"
        ),
        pytest.param(
            np.index_exp[every, b"x":], "Dimension y wrong indexing: b'x' of <class 'bytes'>", id="scale-value-type"
        ),
        pytest.param(np.index_exp[every, 100.0], "Dimension y wrong indexing: 100.0 is out of range", id="scale-range"),
        # the conversion of a step
        pytest.param(
            np.index_exp[start::0], "TimeDimension t wrong indexing: step shall not be zero", id="zero-step-fancy-slice"
        ),
        pytest.param(
            np.index_exp[::1.0],
            "TimeDimension t wrong indexing: step shall be an integer or a timedelta, got 1.0",
            id="time-float-step",
        ),
        pytest.param(
            np.index_exp[:: timedelta(0)],
            "TimeDimension t wrong indexing: step shall not be zero",
            id="time-zero-timedelta-step",
        ),
        pytest.param(
            np.index_exp[:: timedelta(minutes=30)],
            "TimeDimension t wrong indexing: step 0:30:00 is not a multiple of the axis step 1:00:00",
            id="time-step-not-a-multiple",
        ),
        pytest.param(
            np.index_exp[every, every, every, ::1.0],
            "Dimension layers wrong indexing: layers has no scale for a float step",
            id="labels-float-step",
        ),
        pytest.param(
            np.index_exp[every, ::0.0], "Dimension y wrong indexing: step shall not be zero", id="scale-zero-step"
        ),
        pytest.param(
            np.index_exp[every, ::0.3],
            "Dimension y wrong indexing: step 0.3 is not a multiple of the scale step -0.5",
            id="scale-step-not-a-multiple",
        ),
        pytest.param(
            np.index_exp[every, ::"a"],
            "Dimension y wrong indexing: step shall be an integer or a float, got 'a'",
            id="scale-string-step",
        ),
        # the conversion of a slice and of one index
        pytest.param(
            np.index_exp[True:],
            "TimeDimension t wrong indexing: booleans are not valid in a slice",
            id="boolean-in-a-slice",
        ),
        pytest.param(
            np.index_exp[start:"x"],
            "'start' and 'stop' of TimeDimension t slice shall be of the same type",
            id="start-and-stop-of-two-types",
        ),
        pytest.param(
            np.index_exp[every, start],
            "Dimension y wrong indexing: 2024-01-01 00:00:00+00:00",
            id="datetime-on-a-scale",
        ),
        pytest.param(np.index_exp[100], "TimeDimension t wrong indexing: 100 is out of range", id="position-range"),
        # the expression as a whole
        pytest.param(
            None,
            "Only integers, floats, strings, datetime, tuples, slices (`:`) and ellipsis (`...`) are valid indices",
            id="invalid-type",
        ),
        pytest.param((..., ...), "An index can only have a single ellipsis (`...`)", id="two-ellipses"),
        pytest.param(
            np.index_exp[5:2],
            "Invalid indexing: some of the axes result in zero length: subset shape (0, 10, 10, 5), "
            "item (slice(5, 2, None),)",
            id="zero-length",
        ),
        # the errors of the built-in kind the conversion meets: the texts are theirs
        pytest.param((0, 0, 0, 0, 0), "tuple index out of range", id="too-many-indices"),
        pytest.param((..., 0, 0, 0, 0, 0), "tuple index out of range", id="too-many-indices-after-an-ellipsis"),
        pytest.param(np.index_exp[0:5:0], "slice step cannot be zero", id="zero-step-of-a-plain-slice"),
    ]
