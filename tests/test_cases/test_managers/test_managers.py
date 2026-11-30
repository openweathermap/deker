import inspect
import os
import uuid

from datetime import datetime, timedelta

import pytest

from deker_tools.time import get_utc
from pytest_mock import MockerFixture

from deker.ABC.base_managers import BaseAbstractManager
from deker.arrays import Array, VArray
from deker.client import Client
from deker.collection import Collection
from deker.errors import (
    DekerArrayAlreadyExistsError,
    DekerArrayError,
    DekerFilterError,
    DekerInvalidManagerCallError,
    DekerValidationError,
)
from deker.managers import DataManager, FilteredManager, VArrayManager
from deker.schemas import (
    ArraySchema,
    AttributeSchema,
    DimensionSchema,
    TimeDimensionSchema,
    VArraySchema,
)


class TestDataManagerMethods:
    @pytest.mark.parametrize("array_params", [{}, {"id_": str(uuid.uuid4())}])
    def test_manager_create_array(self, collection_manager, array_params):
        """Tests if manager can create array.

        :param collection_manager: fixture
        """
        array = collection_manager.create(**array_params)
        assert isinstance(array, Array)
        if array_params.get("id_"):
            assert array.id == array_params["id_"]

    @pytest.mark.parametrize(
        "id_",
        [
            pytest.param(str(uuid.uuid4())[:-10], id="random-without-10-chars"),  # a fixed id for pytest-xdist
            "123",
            "{20f5484b-88ae-49b0-8af0-3a389b4917dd}",
            "20f5484b88ae49b08af03a389b4917dd",
        ],
    )
    def test_manager_create_array_fail_bad_id(self, collection_manager, id_):
        """Tests if manager returns error on incorrect id param.

        :param collection_manager: fixture
        :param id_: incorrect uuid
        """
        with pytest.raises(DekerValidationError):
            collection_manager.create(id_=id_)

    def test_manager_create_array_fail_exists(self, inserted_array: Array, collection_manager, root_path):
        """Tests if manager returns error on trying to create array with uuid of existing array.

        :param inserted_array: fixture
        :param collection_manager: fixture
        :param root_path: root of the storage, which the text does not name
        """
        with pytest.raises(DekerArrayAlreadyExistsError) as e:
            collection_manager.create(id_=inserted_array.id)
        assert isinstance(e.value, DekerArrayError)
        assert isinstance(e.value, DekerValidationError)
        assert str(e.value) == (
            f"Array with id {inserted_array.id} already exists in collection {inserted_array.collection}"
        )
        assert str(root_path) not in str(e.value)

    @pytest.mark.parametrize(
        ("existing", "manager"),
        [
            pytest.param("inserted_array_with_attributes", "collection_manager_with_attributes", id="array"),
            pytest.param("inserted_varray_with_attributes", "va_collection_manager_with_attributes", id="varray"),
        ],
    )
    @pytest.mark.parametrize(
        ("same_id", "value", "by_id"),
        [
            pytest.param(False, 3, False, id="same-primary-attributes"),
            pytest.param(True, 4, True, id="same-id"),
            pytest.param(True, 3, False, id="same-id-and-primary-attributes"),
        ],
    )
    def test_manager_create_fails_on_an_existing_array(
        self, existing: str, manager: str, same_id: bool, value: int, by_id: bool, root_path, request
    ):
        """The same primary attributes or the same id: one error, a validation and an array error, without a path.

        The primary attributes are checked first, so an array of the same id and primary attributes is named by them.
        """
        array = request.getfixturevalue(existing)
        kwargs = {"id_": array.id} if same_id else {}
        with pytest.raises(DekerArrayAlreadyExistsError) as e:
            request.getfixturevalue(manager).create(
                primary_attributes={"primary_attribute": value},
                custom_attributes=dict(array.custom_attributes),
                **kwargs,
            )
        assert isinstance(e.value, DekerArrayError)
        assert isinstance(e.value, DekerValidationError)
        found = f"id {array.id}" if by_id else "primary attributes {'primary_attribute': 3}"
        name = type(array).__name__
        assert str(e.value) == f"{name} with {found} already exists in collection {array.collection}"
        assert str(root_path) not in str(e.value)

    def test_get_array_by_id(self, inserted_array: Array, collection_manager):
        """Tests possibility of getting an array by id.

        :param inserted_array: fixture
        :param collection_manager: fixture
        """
        filter = collection_manager.filter({"id": inserted_array.id})
        array = filter.first()
        assert array
        assert array.id == inserted_array.id
        assert array.collection == inserted_array.collection
        assert array._vid == inserted_array._vid
        assert array._v_position == inserted_array._v_position

    def test_get_array_by_id_no_such_id(self, inserted_array: Array, collection_manager):
        """Tests if None is returned if there is no such id.

        :param inserted_array: fixture
        :param collection_manager: fixture
        """
        no_such_id = str(uuid.uuid4())
        filter = collection_manager.filter({"id": no_such_id})
        array = filter.first()
        assert array is None

    def test_get_array_by_id_empty_collection(self, array: Array, collection_manager):
        """Tests if None is returned if collection is empty.

        :param array: fixture
        :param collection_manager: fixture
        """
        filter = collection_manager.filter({"id": array.id})
        array = filter.first()
        assert array is None

    @pytest.mark.parametrize("property_name", ["first", "last"])
    def test_get_array_by_primary_attribute(
        self,
        inserted_array_with_attributes: Array,
        collection_manager_with_attributes,
        property_name: str,
    ):
        """Tests possibility of getting an array by primary attributes.

        :param inserted_array_with_attributes: fixture
        :param collection_manager_with_attributes: fixture
        """

        getter = getattr(
            collection_manager_with_attributes.filter({**inserted_array_with_attributes.primary_attributes}),
            property_name,
        )
        array = getter()
        assert array
        assert array.id == inserted_array_with_attributes.id
        assert array.collection == inserted_array_with_attributes.collection
        assert array._vid == inserted_array_with_attributes._vid
        assert array._v_position == inserted_array_with_attributes._v_position

    @pytest.mark.parametrize("property_name", ["first", "last"])
    def test_get_array_by_primary_attribute_datetime(
        self,
        client: Client,
        property_name: str,
    ):
        """Tests possibility of getting an array by datetme primary attributes.

        :param client: fixture
        :param property_name: option
        """
        dims = [
            TimeDimensionSchema(name="time", size=10, start_value="$dt", step=timedelta(hours=1)),
            DimensionSchema(name="y", size=10),
            DimensionSchema(name="x", size=10),
        ]
        attrs = [
            AttributeSchema(name="dt", dtype=datetime, primary=True),
            AttributeSchema(name="some", dtype=float, primary=False),
        ]
        schema = ArraySchema(dimensions=dims, attributes=attrs, dtype=float, fill_value=-9999)
        try:
            collection = client.create_collection("tm_collection", schema)
        except BaseException:
            client.get_collection("tm_collection")
            collection = client.create_collection("tm_collection", schema)

        try:
            now = datetime.now()
            primary_attr = {"dt": now}
            array = collection.create(primary_attr)
            assert array.primary_attributes == primary_attr
            assert get_utc(now).isoformat() in os.listdir(collection.path / "array_symlinks")

            getter = getattr(
                collection.filter({"dt": now.isoformat()}),
                property_name,
            )
            found_array = getter()
            assert found_array.id == array.id
        finally:
            collection.delete()

    @pytest.mark.parametrize("property_name", ["first", "last"])
    def test_get_varray_by_primary_attribute_datetime(
        self,
        client: Client,
        property_name: str,
    ):
        """Tests possibility of getting an array by datetme primary attributes.

        :param client: fixture
        :param property_name: option
        """
        dims = [
            TimeDimensionSchema(name="time", size=10, start_value="$dt", step=timedelta(hours=1)),
            DimensionSchema(name="y", size=10),
            DimensionSchema(name="x", size=10),
        ]
        attrs = [
            AttributeSchema(name="dt", dtype=datetime, primary=True),
            AttributeSchema(name="some", dtype=float, primary=False),
        ]
        schema = VArraySchema(dimensions=dims, attributes=attrs, dtype=float, fill_value=-9999, vgrid=(1, 1, 1))

        try:
            collection = client.create_collection("tm_collection", schema)
        except BaseException:
            client.get_collection("tm_collection")
            collection = client.create_collection("tm_collection", schema)

        try:
            now = datetime.now()
            primary_attr = {"dt": now}
            array = collection.create(primary_attr)
            assert array.primary_attributes == primary_attr
            assert get_utc(now).isoformat() in os.listdir(collection.path / "varray_symlinks")

            getter = getattr(
                collection.filter({"dt": now.isoformat()}),
                property_name,
            )
            found_array = getter()
            assert found_array.id == array.id
        finally:
            collection.delete()

    @pytest.mark.parametrize("property_name", ["first", "last"])
    def test_get_array_by_primary_attribute_no_such_attribute(
        self,
        inserted_array_with_attributes: Array,
        collection_manager_with_attributes,
        property_name: str,
    ):
        """Tests None is returned if there is no array with such primary attributes.

        :param inserted_array_with_attributes: fixture
        :param collection_manager_with_attributes: fixture
        """
        attrs = {a: "no_such_value" for a in inserted_array_with_attributes.primary_attributes}
        getter = getattr(
            collection_manager_with_attributes.filter({**attrs}),
            property_name,
        )
        array = getter()
        assert array is None

    @pytest.mark.parametrize("property_name", ["first", "last"])
    def test_get_array_by_primary_attribute_empty_collection(
        self,
        array_with_attributes: Array,
        collection_manager_with_attributes,
        property_name: str,
    ):
        """Tests None is returned if collection is empty.

        :param array_with_attributes: fixture
        :param collection_manager_with_attributes: fixture
        """
        getter = getattr(
            collection_manager_with_attributes.filter({**array_with_attributes.primary_attributes}),
            property_name,
        )
        array = getter()
        assert array is None

    def test_get_array_by_primary_attribute_fails_too_many_attrs(
        self,
        inserted_array_with_attributes: Array,
        collection_manager_with_attributes,
    ):
        """Tests if filtering fails of there is too many attributes

        :param inserted_array_with_attributes: Existing array
        :param collection_manager_with_attributes: Manager to test
        """
        with pytest.raises(DekerFilterError) as error:
            collection_manager_with_attributes.filter(
                {**inserted_array_with_attributes.primary_attributes, "extra": 12}
            ).first()
        assert "Some arguments don't exist in schema: 'extra'" == str(error.value)

        with pytest.raises(DekerFilterError) as error:
            collection_manager_with_attributes.filter(
                {**inserted_array_with_attributes.primary_attributes, "extra": 12}
            ).last()
        assert "Some arguments don't exist in schema: 'extra'" == str(error.value)

    def test_get_array_by_primary_attribute_absence(
        self,
        inserted_array_with_attributes: Array,
        collection_manager_with_attributes,
    ):
        with pytest.raises(DekerFilterError, match="primary_attribute is missing"):
            collection_manager_with_attributes.filter({"extra": 12}).first()

        with pytest.raises(DekerFilterError, match="primary_attribute is missing"):
            collection_manager_with_attributes.filter({"extra": 12}).last()

    def test_filter_without_primary_attributes_in_schema_accepts_an_id_only(
        self, inserted_array: Array, collection_manager
    ):
        """A collection whose schema has no primary attributes can be filtered by an id and by nothing else."""
        assert collection_manager.filter({"id": inserted_array.id}).first().id == inserted_array.id
        with pytest.raises(DekerFilterError, match="by the id or by all the primary attributes"):
            collection_manager.filter({"extra": 12}).first()
        with pytest.raises(DekerFilterError, match="by the id or by all the primary attributes"):
            collection_manager.filter({"extra": 12}).last()


class TestDataManagerMethodsVArray:
    @pytest.mark.parametrize("varray_params", [{}, {"id_": str(uuid.uuid4())}])
    def test_manager_create_varray(self, va_collection_manager, varray_params):
        """Tests if manager can create VArray.

        :param va_collection_manager: fixture
        """
        varray = va_collection_manager.create(**varray_params)
        assert isinstance(varray, VArray)
        if varray_params.get("id_"):
            assert varray.id == varray_params["id_"]

    @pytest.mark.parametrize(
        "id_",
        [
            pytest.param(str(uuid.uuid4())[:-1], id="random-without-1-char"),  # a fixed id for pytest-xdist
            "123",
            "{20f5484b-88ae-49b0-8af0-3a389b4917dd}",
            "20f5484b88ae49b08af03a389b4917dd",
        ],
    )
    def test_manager_create_varray_fail_bad_id(self, va_collection_manager, id_):
        """Tests if manager returns error on incorrect id param.

        :param va_collection_manager: fixture
        :param id_: incorrect uuid
        """
        with pytest.raises(DekerValidationError):
            va_collection_manager.create(id_=id_)

    def test_manager_create_varray_fail_exists(self, inserted_varray: VArray, va_collection_manager, root_path):
        """Tests if manager returns error on trying to create varray with uuid of existing varray.

        :param inserted_varray: fixture
        :param va_collection_manager: fixture
        :param root_path: root of the storage, which the text does not name
        """
        with pytest.raises(DekerArrayAlreadyExistsError) as e:
            va_collection_manager.create(id_=inserted_varray.id)
        assert isinstance(e.value, DekerArrayError)
        assert isinstance(e.value, DekerValidationError)
        assert str(e.value) == (
            f"VArray with id {inserted_varray.id} already exists in collection {inserted_varray.collection}"
        )
        assert str(root_path) not in str(e.value)

    def test_get_array_by_id(self, inserted_varray: VArray, va_collection_manager):
        """Tests possibility of getting an array by id.

        :param inserted_varray: fixture
        :param va_collection_manager: fixture
        """
        filter = va_collection_manager.filter({"id": inserted_varray.id})
        array = filter.first()
        assert array
        assert array.id == inserted_varray.id
        assert array.collection == inserted_varray.collection

    def test_get_varray_by_id_no_such_id(self, inserted_varray: VArray, va_collection_manager):
        """Tests if None is returned if there is no such id.

        :param inserted_varray: fixture
        :param va_collection_manager: fixture
        """
        no_such_id = str(uuid.uuid4())
        filter = va_collection_manager.filter({"id": no_such_id})
        array = filter.first()
        assert array is None

    def test_get_varray_by_id_empty_collection(self, varray: VArray, va_collection_manager):
        """Tests if None is returned if collection is empty.

        :param varray: fixture
        :param va_collection_manager: fixture
        """
        filter = va_collection_manager.filter({"id": varray.id})
        array = filter.first()
        assert array is None

    @pytest.mark.parametrize("property_name", ["first", "last"])
    def test_get_varray_by_primary_attribute(
        self,
        inserted_varray_with_attributes: VArray,
        va_collection_manager_with_attributes,
        property_name: str,
    ):
        """Tests possibility of getting an array by primary attributes.

        :param inserted_varray_with_attributes: fixture
        :param va_collection_manager_with_attributes: fixture
        """

        getter = getattr(
            va_collection_manager_with_attributes.filter({**inserted_varray_with_attributes.primary_attributes}),
            property_name,
        )
        array = getter()
        assert array
        assert array.id == inserted_varray_with_attributes.id
        assert array.collection == inserted_varray_with_attributes.collection

    @pytest.mark.parametrize("property_name", ["first", "last"])
    def test_get_varray_by_primary_attribute_no_such_attribute(
        self,
        inserted_varray_with_attributes: VArray,
        va_collection_manager_with_attributes,
        property_name: str,
    ):
        """Tests None is returned if there is no array with such primary attributes.

        :param inserted_varray_with_attributes: fixture
        :param va_collection_manager_with_attributes: fixture
        """
        attrs = {a: "no_such_value" for a in inserted_varray_with_attributes.primary_attributes}
        getter = getattr(
            va_collection_manager_with_attributes.filter({**attrs}),
            property_name,
        )
        array = getter()
        assert array is None

    @pytest.mark.parametrize("property_name", ["first", "last"])
    def test_get_varray_by_primary_attribute_empty_collection(
        self,
        varray_with_attributes: VArray,
        va_collection_manager_with_attributes,
        property_name: str,
    ):
        """Tests None is returned if collection is empty.

        :param varray_with_attributes: fixture
        :param va_collection_manager_with_attributes: fixture
        """
        getter = getattr(
            va_collection_manager_with_attributes.filter({**varray_with_attributes.primary_attributes}),
            property_name,
        )
        array = getter()
        assert array is None

    def test_get_array_by_primary_attribute_fails_too_many_attrs(
        self,
        inserted_array_with_attributes: Array,
        va_collection_manager_with_attributes,
    ):
        """Tests if filtering fails if there is too many attributes

        :param inserted_array_with_attributes: Existing array
        :param va_collection_manager_with_attributes: Manager to test
        """
        with pytest.raises(DekerFilterError) as error:
            va_collection_manager_with_attributes.filter(
                {**inserted_array_with_attributes.primary_attributes, "extra": 12}
            ).first()
        assert "Some arguments don't exist in schema: 'extra'" == str(error.value)

        with pytest.raises(DekerFilterError) as error:
            va_collection_manager_with_attributes.filter(
                {**inserted_array_with_attributes.primary_attributes, "extra": 12}
            ).last()
        assert "Some arguments don't exist in schema: 'extra'" == str(error.value)

    def test_get_varray_by_primary_attribute_absence(
        self,
        inserted_varray_with_attributes: Array,
        va_collection_manager_with_attributes,
    ):
        with pytest.raises(DekerFilterError):
            va_collection_manager_with_attributes.filter({"extra": 12}).first()

        with pytest.raises(DekerFilterError):
            va_collection_manager_with_attributes.filter({"extra": 12}).last()


class TestArrayManager:
    def test_array_manager_in_varray_collection_create(self, varray_collection: Collection):
        """Tests if it is possible to create Array in VArray collection with array manager."""
        varray = varray_collection.create()
        varray[0, 0, 0:1].update([4.0])

        array = varray_collection.arrays.create({"vid": varray.id, "v_position": (0, 1, 0)})
        expected_array = varray_collection.arrays.filter({"vid": varray.id, "v_position": (0, 1, 0)}).last()
        assert array.id == expected_array.id
        assert array.primary_attributes == expected_array.primary_attributes


class TestVarrayManger:
    def test_varrays_manager_creates_varrays(self, varray_collection: Collection):
        varray = varray_collection.varrays.create()
        expected_array = varray_collection.varrays.filter({"id": varray.id}).last()
        assert varray.id == expected_array.id
        assert varray.primary_attributes == expected_array.primary_attributes

    def test_data_manager_without_varray_adapter_cannot_create_varrays(
        self, varray_collection: Collection, local_array_adapter
    ):
        """Tests if DataManager of a VArray collection refuses to work without a VArray adapter."""
        manager = DataManager(varray_collection, local_array_adapter)
        with pytest.raises(DekerInvalidManagerCallError):
            manager.create()
        with pytest.raises(DekerInvalidManagerCallError):
            manager._adapter  # noqa: B018

    def test_varrays_manager_create_raises_without_varray_schema(
        self, array_collection: Collection, local_array_adapter, local_varray_adapter
    ):
        """Tests if VArrayManager refuses to create VArrays in a collection without VArraySchema."""
        manager = VArrayManager(array_collection, local_array_adapter, local_varray_adapter)
        with pytest.raises(DekerInvalidManagerCallError):
            manager.create()


if __name__ == "__main__":
    pytest.main()


class TestFilteredManagerAdapters:
    def test_varray_schema_without_a_varray_adapter_raises(self, varray_collection: Collection, local_array_adapter):
        """Filtering VArrays needs their adapter: a manager built without it is refused at once."""
        with pytest.raises(DekerInvalidManagerCallError, match="missing varray adapter"):
            FilteredManager(
                varray_collection,
                local_array_adapter,
                None,
                schema=varray_collection.varray_schema,
                filters={"id": "x"},
            )

    def test_array_schema_needs_no_varray_adapter(self, array_collection: Collection, local_array_adapter):
        manager = FilteredManager(
            array_collection,
            local_array_adapter,
            None,
            schema=array_collection.array_schema,
            filters={"id": str(uuid.uuid4())},
        )
        assert manager.first() is None

    @pytest.mark.parametrize("id_", ["x", "", "12345678-1234-5678-1234-56781234567g", 1, None])
    def test_filter_by_an_invalid_id_raises(self, array_collection: Collection, id_):
        with pytest.raises(DekerValidationError, match="Invalid array id"):
            array_collection.filter({"id": id_}).first()


# the array, how its collection finds it, the lookup of its adapter that the filter reaches
LOOKUPS_FOR_THE_DELETION = [
    pytest.param("inserted_array_with_attributes", "arrays", "id", "get_by_id", id="Array by id"),
    pytest.param(
        "inserted_array_with_attributes",
        "arrays",
        "primary attributes",
        "get_by_primary_attributes",
        id="Array by primary attributes",
    ),
    pytest.param("inserted_varray", "varrays", "id", "get_by_id", id="VArray by id"),
]


class TestFilterForTheDeletion:
    """``filter(..., for_deletion=True)`` asks the lookup of the adapter for the deletion; no other filter does."""

    def test_filter_takes_for_deletion_by_name_only(self):
        parameter = inspect.signature(BaseAbstractManager.filter).parameters["for_deletion"]
        assert (parameter.kind, parameter.default) == (inspect.Parameter.KEYWORD_ONLY, False)

    @pytest.mark.parametrize("for_deletion", [True, False, None], ids=["deletion", "not deletion", "not given"])
    @pytest.mark.parametrize(("fixture", "manager", "by", "lookup"), LOOKUPS_FOR_THE_DELETION)
    def test_flag_reaches_the_lookup_of_the_adapter(
        self,
        request: pytest.FixtureRequest,
        mocker: MockerFixture,
        fixture: str,
        manager: str,
        by: str,
        lookup: str,
        for_deletion: bool | None,
    ):
        array = request.getfixturevalue(fixture)
        spy = mocker.spy(type(array._adapter), lookup)
        filters = {"id": array.id} if by == "id" else {"primary_attribute": 3}
        filtered = getattr(array._collection, manager)
        found = (
            filtered.filter(filters).first()
            if for_deletion is None
            else filtered.filter(filters, for_deletion=for_deletion).first()
        )
        assert found.id == array.id
        assert spy.call_count == 1
        assert spy.call_args.kwargs == {"for_deletion": bool(for_deletion)}
