"""Tests of the errors module."""

import copy
import pickle

import pytest

from cantok import SimpleToken, TimeoutToken
from deker_tools.cancel import TokenCancelledError, TokenTimeoutError

from deker.errors import (
    DekerArrayAlreadyExistsError,
    DekerArrayError,
    DekerAttributesError,
    DekerBaseApplicationError,
    DekerCancelledError,
    DekerCriticalError,
    DekerExceptionGroup,
    DekerIndexError,
    DekerLockError,
    DekerTimeoutError,
    DekerTrashError,
    DekerValidationError,
    DekerVSubsetError,
    TokenErrorConverter,
)


class TestDekerVSubsetError:
    """The error of a virtual subset lists the exceptions of its threads, numbered from one."""

    def test_str_enumerates_the_exceptions(self):
        error = DekerVSubsetError("Data MAY BE NOW CORRUPTED", ["ValueError: Array 1", "OSError: Array 2"])
        assert str(error) == "Data MAY BE NOW CORRUPTED; exceptions:\n\n1) ValueError: Array 1\n2) OSError: Array 2 "
        assert error.message == "Data MAY BE NOW CORRUPTED"
        assert error.exceptions == ["ValueError: Array 1", "OSError: Array 2"]

    def test_str_without_exceptions(self):
        error = DekerVSubsetError("nothing happened", [])
        assert str(error) == "nothing happened; exceptions:\n\n "

    def test_is_an_application_error(self):
        assert issubclass(DekerVSubsetError, DekerBaseApplicationError)

    @pytest.mark.parametrize("group_class", [DekerExceptionGroup, DekerVSubsetError])
    def test_holds_no_errors_when_none_given(self, group_class: type[DekerExceptionGroup]):
        """The groups made without the errors, by the adapters of the server and by housekeeper, hold none."""
        error = group_class("written partly", ["OSError: Array 1"])
        assert error.errors == ()
        assert error.args == ("written partly", ["OSError: Array 1"])

    @pytest.mark.parametrize("group_class", [DekerExceptionGroup, DekerVSubsetError])
    def test_holds_the_errors_given_and_keeps_its_text(self, group_class: type[DekerExceptionGroup]):
        failures = (OSError("disk full"), DekerLockError("held"))
        error = group_class("written partly", ["OSError: Array 1", "DekerLockError: Array 2"], errors=failures)
        assert error.errors is failures
        assert error.message == "written partly"
        assert error.exceptions == ["OSError: Array 1", "DekerLockError: Array 2"]
        assert error.args == ("written partly", ["OSError: Array 1", "DekerLockError: Array 2"])
        assert str(error) == "written partly; exceptions:\n\n1) OSError: Array 1\n2) DekerLockError: Array 2 "

    def test_errors_are_keyword_only(self):
        with pytest.raises(TypeError):
            DekerVSubsetError("written partly", [], (OSError("disk full"),))

    def test_errors_survive_pickle_and_copy(self):
        error = DekerVSubsetError("written partly", ["OSError: Array 1"], errors=(OSError("disk full"),))
        for twin in (pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
            assert type(twin) is DekerVSubsetError
            assert str(twin) == str(error)
            assert [repr(failure) for failure in twin.errors] == ["OSError('disk full')"]


class TestDekerLockError:
    """The lock error stays a plain error; the one of a VArray write holds the lock errors of its Arrays."""

    def test_holds_no_errors_when_none_given(self):
        error = DekerLockError("held by a writer")
        assert error.errors == ()
        assert str(error) == "held by a writer"
        assert error.args == ("held by a writer",)
        assert repr(error) == "DekerLockError('held by a writer')"

    def test_holds_the_errors_given_and_keeps_its_text(self):
        locks = (DekerLockError("held 1"), DekerLockError("held 2"))
        error = DekerLockError("2 of 2 Arrays were not released in time", errors=locks)
        assert error.errors is locks
        assert str(error) == "2 of 2 Arrays were not released in time"
        assert error.args == ("2 of 2 Arrays were not released in time",)

    def test_errors_are_keyword_only(self):
        error = DekerLockError("held", (DekerLockError("held 1"),))
        assert len(error.args) == 2
        assert error.errors == ()

    def test_errors_survive_pickle_and_copy(self):
        error = DekerLockError("held", errors=(DekerLockError("held 1"),))
        for twin in (pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
            assert type(twin) is DekerLockError
            assert str(twin) == "held"
            assert twin.args == ("held",)
            assert [str(lock) for lock in twin.errors] == ["held 1"]


class TestDekerValidationError:
    """The validation error is a plain error again: it names no dictionaries and takes no keyword arguments."""

    def test_names_no_dictionaries(self):
        error = DekerValidationError("bad")
        assert str(error) == "bad"
        assert error.args == ("bad",)
        assert not hasattr(error, "parameters")
        assert not hasattr(error, "dictionaries")

    @pytest.mark.parametrize("keyword", ["parameters", "dictionaries"])
    def test_takes_no_keyword_arguments(self, keyword: str):
        with pytest.raises(TypeError):
            DekerValidationError("bad", **{keyword: ("custom_attributes",)})


@pytest.mark.parametrize(
    ("error_class", "array_error"),
    [
        pytest.param(DekerAttributesError, False, id="attributes"),
        pytest.param(DekerArrayAlreadyExistsError, True, id="already-exists"),
    ],
)
def test_precise_validation_errors_are_validation_errors(error_class: type[DekerValidationError], array_error: bool):
    """The precise errors are caught as validation errors, as before; only the existing array is an array error too."""
    assert issubclass(error_class, DekerValidationError)
    assert issubclass(error_class, DekerArrayError) is array_error
    assert not issubclass(DekerValidationError, error_class)
    assert not issubclass(DekerArrayError, error_class)


class TestDekerAttributesError:
    """The error of the attributes names the dictionaries of the arguments it is in; its text and its args are plain."""

    @pytest.mark.parametrize(
        ("keywords", "dictionaries"),
        [
            pytest.param({}, (), id="not-given"),
            pytest.param({"dictionaries": ("custom_attributes",)}, ("custom_attributes",), id="one"),
            pytest.param(
                {"dictionaries": ("primary_attributes", "custom_attributes")},
                ("primary_attributes", "custom_attributes"),
                id="both",
            ),
        ],
    )
    def test_dictionaries_survive_pickle_and_copy(self, keywords: dict, dictionaries: tuple):
        """The errors cross the processes pickled: the text and the dictionaries come back."""
        error = DekerAttributesError("bad", **keywords)
        assert error.dictionaries == dictionaries
        assert str(error) == "bad"
        assert error.args == ("bad",)
        assert repr(error) == "DekerAttributesError('bad')"
        for twin in (pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
            assert type(twin) is DekerAttributesError
            assert str(twin) == "bad"
            assert twin.args == ("bad",)
            assert twin.dictionaries == dictionaries

    def test_dictionaries_are_keyword_only(self):
        error = DekerAttributesError("bad", ("custom_attributes",))
        assert error.args == ("bad", ("custom_attributes",))
        assert error.dictionaries == ()


class TestDekerArrayAlreadyExistsError:
    """The error of an array that exists already is a validation error and an array error with its text."""

    MESSAGE = "Array with id 0c4b4ac1-0e1e-4a3e-9d0e-1a5b2f3c4d5e already exists in collection c"

    def test_survives_pickle_and_copy(self):
        error = DekerArrayAlreadyExistsError(self.MESSAGE)
        assert repr(error) == f"DekerArrayAlreadyExistsError({self.MESSAGE!r})"
        for twin in (pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
            assert type(twin) is DekerArrayAlreadyExistsError
            assert str(twin) == self.MESSAGE
            assert not hasattr(twin, "dictionaries")

    def test_validation_error_comes_first(self):
        """A handler looked up along the bases finds the validation error before the array error."""
        assert DekerArrayAlreadyExistsError.__mro__[:4] == (
            DekerArrayAlreadyExistsError,
            DekerValidationError,
            DekerArrayError,
            DekerBaseApplicationError,
        )

    @pytest.mark.parametrize("caught", [DekerValidationError, DekerArrayError, DekerBaseApplicationError])
    def test_caught_by_each_base(self, caught: type[DekerBaseApplicationError]):
        with pytest.raises(caught) as error:
            raise DekerArrayAlreadyExistsError(self.MESSAGE)
        assert type(error.value) is DekerArrayAlreadyExistsError


class TestDekerIndexError:
    """The error of a wrong index or of data that does not fit the index is an error of DEKER and an ``IndexError``."""

    MESSAGE = "Dimension x wrong indexing: 10 is out of range"

    @pytest.mark.parametrize(
        ("base", "expected"),
        [
            pytest.param(DekerBaseApplicationError, True, id="deker"),
            pytest.param(IndexError, True, id="index"),
            pytest.param(LookupError, True, id="lookup"),
            pytest.param(DekerArrayError, False, id="not-array"),
            pytest.param(DekerValidationError, False, id="not-validation"),
            pytest.param(KeyError, False, id="not-key"),
        ],
    )
    def test_bases(self, base: type[Exception], expected: bool):
        assert issubclass(DekerIndexError, base) is expected
        assert not issubclass(base, DekerIndexError)

    def test_deker_error_comes_first(self):
        assert DekerIndexError.__mro__[:3] == (DekerIndexError, DekerBaseApplicationError, IndexError)

    @pytest.mark.parametrize("caught", [IndexError, DekerBaseApplicationError, LookupError])
    def test_old_handlers_catch_it(self, caught: type[Exception]):
        """Code that catches the built-in ``IndexError`` goes on catching it."""
        with pytest.raises(caught) as error:
            raise DekerIndexError(self.MESSAGE)
        assert type(error.value) is DekerIndexError
        assert str(error.value) == self.MESSAGE

    def test_survives_pickle_and_copy(self):
        error = DekerIndexError(self.MESSAGE)
        assert repr(error) == f"DekerIndexError({self.MESSAGE!r})"
        for twin in (pickle.loads(pickle.dumps(error)), copy.copy(error), copy.deepcopy(error)):
            assert type(twin) is DekerIndexError
            assert str(twin) == self.MESSAGE
            assert twin.args == (self.MESSAGE,)


class TestCancellationErrors:
    """A cancelled operation raises DekerCancelledError; a read over its timeout raises its subclass."""

    def test_cancel_error_is_an_application_error(self):
        assert issubclass(DekerCancelledError, DekerBaseApplicationError)

    def test_timeout_error_is_a_cancel_error(self):
        assert issubclass(DekerTimeoutError, DekerCancelledError)


class TestTokenErrorConverter:
    """The errors of the tokens of deker-tools become the errors of DEKER, without a chain of tracebacks."""

    @pytest.mark.parametrize(
        ("raised", "expected"),
        [
            pytest.param(TokenTimeoutError("time is over", TimeoutToken(1)), DekerTimeoutError, id="timeout"),
            pytest.param(TokenCancelledError("cancelled", SimpleToken()), DekerCancelledError, id="cancelled"),
        ],
    )
    def test_token_errors_become_deker_errors(self, raised, expected):
        with pytest.raises(expected) as error, TokenErrorConverter():
            raise raised
        assert type(error.value) is expected
        assert str(error.value) == str(raised)
        assert error.value.__cause__ is None
        assert error.value.__suppress_context__ is True

    @pytest.mark.parametrize(
        "raised",
        [
            pytest.param(DekerLockError("held"), id="deker-error"),
            pytest.param(ValueError("value"), id="other-error"),
        ],
    )
    def test_other_errors_pass_as_they_are(self, raised):
        with pytest.raises(type(raised)) as error, TokenErrorConverter():
            raise raised
        assert error.value is raised

    def test_nothing_happens_without_an_error(self):
        with TokenErrorConverter():
            result = 1
        assert result == 1


class TestCriticalAndTrashErrors:
    """The critical error stands apart from the errors of Deker, so nobody catches it with them; the error of the
    trash is one of them.
    """

    def test_critical_error_is_not_an_error_of_deker(self):
        assert issubclass(DekerCriticalError, Exception)
        assert not issubclass(DekerCriticalError, DekerBaseApplicationError)

    def test_trash_error_is_an_error_of_deker(self):
        assert issubclass(DekerTrashError, DekerBaseApplicationError)
