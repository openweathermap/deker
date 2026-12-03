# Changelog

All notable changes to DEKER™ are listed here, release by release, newest first. Only production
releases are listed; the beta builds that precede them are not. The satellite packages keep their
own changelogs: [deker-local-adapters](https://github.com/openweathermap/deker-local-adapters/blob/main/CHANGELOG.md),
[deker-server-adapters](https://github.com/openweathermap/deker-server-adapters/blob/main/CHANGELOG.md),
[deker-shell](https://github.com/openweathermap/deker-shell/blob/main/CHANGELOG.md) and
[deker-tools](https://github.com/openweathermap/deker-tools/blob/main/CHANGELOG.md).

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), the versions follow
[Semantic Versioning](https://semver.org/).

## [2.0.0]

A major release. The locking protocol changed, so every process working with one storage must be
updated at once, and the satellite packages are released together with it: `deker-local-adapters`,
`deker-server-adapters`, `deker-shell` and `deker-tools` 2.0.0.

### Breaking changes

- Locks work without marker files. A reader holds a shared lock on the file of the array for the
  whole read; a writer takes an exclusive lock and waits for the readers to leave (up to
  `write_lock_timeout`). The locks live in the operating system and are released when a process
  dies, so a killed reader or writer blocks nobody and leaves nothing on the disk. The locks work
  between processes and between containers sharing a volume on one machine; they do not work over
  NFS. All processes working with one storage must run 2.0.0.
- A VArray has no lock of its own anymore: it is written Array by Array, each under the usual
  Array write lock. Writers of different Arrays do not wait for each other, writers of one Array
  queue up. If the Arrays that failed were all still held when the write lock timeout was over, the
  write raises `DekerLockError` (the other Arrays are written; the write can simply be repeated);
  any other failure, alone or among lock timeouts, raises `DekerVSubsetError` listing the causes.
- Writing data follows one rule. Python numbers, lists and tuples are converted to the dtype of the
  collection when every value fits: integers exactly, floats up to rounding, complex numbers by
  both parts. NumPy arrays and NumPy scalars are never converted: their dtype must be the dtype of
  the collection. Everything else raises `DekerValidationError` before anything is written.
- Dimension labels are validated by the schema: a non-empty list or tuple with one label per cell,
  all strings or all floats, without duplicates. Integers, booleans, dicts and mixed labels are
  rejected.
- Filtering by anything but the id or all the primary attributes raises `DekerFilterError` instead of
  `NotImplementedError`; the adapters check the attributes themselves too, so a search without a criterion
  never returns an arbitrary array.
- `Client.check_integrity` has a new signature: `check_integrity(collection=<all>, checks=
  DEFAULT_INTEGRITY_CHECKS, stop_on_error=False, repair=False, workers=1, to_file=False)` and
  returns an `IntegrityReport`. The `level` argument is gone, `stop_on_error` is off by default.
- The types are precise. `Collection[Array]` and `Collection[VArray]` are distinct types,
  `Client.create_collection` picks one by the schema and `Client.get_collection` returns one of them
  or `None`. The adapter interfaces are generic over the path type (`Path` or `Uri`), the array type
  and the storage options; `create()` of an adapter returns the created array, and the array adapters
  implement `get_id_by_primary_attributes(primary_attributes, schema)`: the id of an array without its
  metadata. Code implementing the adapter interfaces must follow.
- A closed client raises `DekerClientError` from every method; the adapters of a closed context
  raise `DekerAdapterClosedError`.
- `deker.validators.validate_custom_attributes_update(schema, primary_attributes, custom_attributes,
  attributes)` lost its `dimensions` argument: the start of a `$`-time dimension left out of an update
  is taken from the current custom attributes, which hold it anyway.
- The dependencies are pinned to the new majors: `deker-tools>=2,<3`, `deker-local-adapters>=2,<3`
  and, in the extras, `deker-server-adapters>=2,<3` and `deker-shell>=2,<3`.
- The adapter interfaces take keyword-only `timeout` and `token` in every operation that waits for a
  lock: `create`, `read_data`, `update`, `clear` and `update_meta_custom_attributes` of the array
  adapters and `create` of the collection adapter. The deletions take keyword-only `background`,
  `_empty_trash` and `token` and no `timeout`: `delete` of the array adapters, `delete` and `clear` of
  the collection adapter; `clear` of the array adapters takes `background` and `_empty_trash` besides
  its `timeout`, `delete_all_by_vid` of the Array adapter takes `token`. New methods: `empty_trash`
  of the collection and the array adapters, `delete_main_file` of the VArray adapter (the json file
  of a VArray, moved after its Arrays). `filter`, `get_by_id` and `get_by_primary_attributes` of the
  array adapters take keyword-only `for_deletion`. The abstract `BaseSubset.update` and
  `BaseSubset.clear` take the keyword-only arguments of `Subset` and `VSubset`. Code implementing the
  adapter interfaces must follow.
- A deletion takes no lock and waits for nobody. `Array.delete`, `VArray.delete`,
  `Collection.delete` and `Collection.clear` move the files to the trash of the storage,
  `<storage>/trash`, at once; the readers and the writers holding the files go on with them, and an
  operation that starts afterwards finds nothing. Then the trash is emptied, which frees the disk
  space. They take `background`: `True` returns right after the moves and empties the trash in a
  daemon thread, whose error goes to the log. A trash not emptied raises `DekerTrashError`: the data
  is no longer available, but its disk space is not freed; the next emptying removes the rest. An
  `Array` is moved in the order: its symlink, its file; a `VArray`: its symlink, its `Arrays` (found
  by their symlinks, without reading their metadata), its json file; a collection in one rename; a
  clearing of a collection moves the directories inside it one by one and removes the symlinks left
  without their files. These rules hold only when every process working with the storage runs 2.0.0.
- The client creates `<storage>/collections` and `<storage>/trash` when it opens, and nothing else
  creates them again. Every operation checks them at its start (the deletions and the clearings
  check the trash too): a missing one raises `DekerCriticalError`, which is not a
  `DekerBaseApplicationError`, with a critical record in the log. The service is meant to stop on it,
  and the client creates the directories again when it opens next time.
- `None` no longer means an argument that is not given: leave the argument out instead. This concerns
  `executor` and `workers` of `Client`, `storage_adapter_type` of `Client.create_collection`,
  `primary_attributes`, `custom_attributes` and `id_` of `Collection.create`, `collection_name` of
  `Client.clear_locks` and `collection` of `Client.check_integrity`. `None` stays where it is a value:
  missing labels, fill values or storage options, `null` attributes, and the answers "not found".
- `read_timeout` and `write_lock_timeout` of `Client` accept a positive `int` only; a `bool`, a
  `float`, zero or a negative number raises `DekerValidationError`.
- A deleted collection raises `DekerCollectionNotExistsError` instead of `DekerInstanceNotExistsError`:
  from `create`, `clear` and the iteration of the `Collection`, and from the operations of its arrays
  and of their subsets. `DekerInstanceNotExistsError` stays for an `Array` or a `VArray` that is gone
  from a collection that exists. Code that catches `DekerInstanceNotExistsError` for a deleted
  collection must catch `DekerCollectionNotExistsError` too.

### Added

- Timeouts. A read is limited from its start to its end by `read_timeout` of the client (60 seconds by
  default) and raises `DekerTimeoutError` when the time is over. A write is never interrupted once it
  has started changing files: its limit is the wait for the lock of each file, `write_lock_timeout`
  of the client, as before. Every read and write takes a keyword-only `timeout` that overrides the
  setting of the client for one call: `read`, `update` and `clear` of subsets,
  `update_custom_attributes` of arrays, `Collection.create`, `Client.create_collection` and
  `Client.collection_from_dict`. The deletions wait for nobody and take none.
- `Client.empty_trash(background=False)` removes everything from the trash of the storage; with
  `background=True` it returns at once and removes in a daemon thread. `DekerTrashError` and
  `DekerCriticalError`.
- `background` and `_empty_trash` of `Subset.clear` and `VSubset.clear`, as the deletions have them;
  their `timeout` stays. `_empty_trash=False` of every deletion and clearing only moves the files, for
  a server that empties the trash itself.
- `filter` of the managers takes keyword-only `for_deletion`: `collection.arrays.filter(query,
  for_deletion=True).first()` looks an array up to delete it, and the adapter may read its metadata
  its own way for that (the local storage reads them without the lock of the file, so a writer does
  not refuse the deletion). Every other lookup reads as before.
- `Client.validate_collection(collection_data)` checks a collection dictionary and builds the
  `Collection` from it without storing it.
- `DekerAttributesError`, a `DekerValidationError`: the attributes of an `Array` or a `VArray` do not
  fit the schema; its `dictionaries` names the dictionaries of the arguments the error is in
  (`primary_attributes`, then `custom_attributes`). A schema attribute passed in the wrong dictionary
  is rejected, and the filter error names the extra arguments.
- `DekerArrayAlreadyExistsError`, a `DekerValidationError` and a `DekerArrayError`: an `Array` or a
  `VArray` with the same primary attributes or the same id already exists (a creation with the id of
  an existing array raised a plain `DekerArrayError`). Its text names the primary attributes or the
  id and the collection, never a path of the storage: `Array with primary attributes {'run': 3}
  already exists in collection forecasts`, `VArray with id <id> already exists in collection
  forecasts`.
- `DekerIndexError`, a `DekerBaseApplicationError` and an `IndexError`: an index expression does not
  fit an `Array` or a `VArray`, or the data of an `update()` do not fit the subset. It replaces the
  built-in `IndexError` of these places, the texts are kept, and the code that catches `IndexError`
  goes on catching it.
- The errors of a VArray write hold the errors of its failed Arrays themselves in `errors`, a tuple in
  the order of the positions of the Arrays: `DekerVSubsetError` (any `DekerExceptionGroup` takes them by
  the keyword-only `errors`) and the `DekerLockError` raised when every failed Array was not released in
  time (`DekerLockError` takes the keyword-only `errors` too). The texts, `exceptions`, `message` and the
  classes are unchanged; an error made without them holds an empty tuple.
- `WaitingReadArrayLock`, a shared lock of an `Array` that waits for the writer up to the timeout of the
  call, and `ClearingArrayLock`, the lock of the directory of an `Array` that a clearing of all its cells
  takes.
- Cancellation. The operations started inside `deker_tools.cancel.cancellation_scope(token)` are
  cancelled with the token: a read stops and raises `DekerCancelledError`, a write stops only if none
  of its files has been started yet. `DekerTimeoutError` is a subclass of `DekerCancelledError`.
- Documentation: the Timeouts and Cancellation page.
- Steps in slices: `array[::2]` and `array[::-1]` work for Array and VArray, in any number of
  dimensions. On a time dimension the step may be a `timedelta` multiple of the dimension step, on
  a scaled dimension a float multiple of the scale step; a labelled dimension takes integer steps
  only. Zero and booleans are rejected. `describe()` and the export to xarray follow the step.
- Writing a number into a slice of a VArray fills the whole slice with it, as it does for an Array.
- The integrity check is rewritten: six named checks (`collections`, `markers`, `arrays`, `links`,
  `data`, `counters`; the first four run by default and do not read the data), a report with a
  finding per problem (check, message, collection, array, path, whether it is repairable),
  `repair=True` to fix what can be fixed (collection directories without their metadata file,
  symlinks, temporary files left by an interrupted operation, stale markers, the start time of Arrays,
  the empty-cell counters) and `workers` for parallel collections. An outdated collection metadata file
  is reported with the diff of the fields and is not rewritten. A collection directory without its
  json file, or with an empty one, is a `collection_unreadable` finding that the repair moves to the
  trash; a temporary file left in a data directory by an interrupted clearing of every cell of an
  `Array` or update of the custom attributes of a `VArray` is a `stray_file` finding that the repair
  removes, unless a live operation holds its main file. A storage moved to another directory breaks
  every symlink, which points at its file by the absolute path: the repair creates them again.
- `py.typed` in the package: the types are checked by the users of DEKER™ too.
- Documentation: the Locks and Step sections rewritten, the Integrity check section added, a
  Changelog page, and the documentation site keeps every released version with a version switcher.

### Changed

- Creating a collection waits for the lock of the collection, up to `write_lock_timeout` or the
  `timeout` of the call, instead of failing at once when another process holds it. The lock is an
  exclusive lock on the json file of the collection, created empty with its directory;
  `<collection>.lock` is not made any more, and the ones of the older versions are left as they are.
  An empty json file is a collection not created yet: it is neither listed nor found.
- A collection named `.` or `..` or with `/` in its name is refused with `DekerValidationError`: the
  name of a collection is one directory under the collections directory. Before, `.` and `..`
  answered that the collection exists, and a name with `/` failed with `FileNotFoundError` or made a
  directory inside another collection.
- `Subset.clear` of every cell of an `Array` (counted by the cells, whatever the shape of the subset)
  puts an empty file in place of the file of the `Array`: it waits for the writer of the `Array` and
  for another such clearing, never for its readers, which read the old file to its end; the old file
  goes to the trash and its space is freed when the trash is emptied. Its `timeout` applies to each of
  the two locks it takes. A clearing of a part waits for the readers and the writer as before.
  `VSubset.clear` deletes the `Arrays` it covers entirely the same way as `Array.delete` and empties
  the trash once at the end.
- `Client` that cannot be opened raises `DekerClientError` with the message of the cause and the
  cause itself chained to it; a `DekerClientError` raised by the adapters is passed through as it
  is instead of being wrapped into another one.
- A VArray finds its Arrays without reading their metadata: it knows their schema, attributes and time
  attributes already and asks the adapter for the id only, so the file of an Array is opened once, for
  the data, instead of twice. A writer holding an Array no longer stops the search for it: the write
  lock of the Array waits for the writer, as it does for the readers.
- Reading and writing cost less: the free memory of the machine is queried only for a request above 1% of
  the memory limit of the client (a smaller one fits anyway, and the query read the system tables on every
  access), the dimensions of an array are built once instead of on every access, and the messages of the
  log are formatted only when they are written. Together with the search without the metadata, reading
  one Array through a VArray takes about half of what it took, reading an Array directly about 40% less.
- Creating a missing Array inside a VArray is serialised: between processes by a lock on the
  file of the VArray, between threads by a thread lock; the loser writes into the Array the winner
  created. Through `deker-server-adapters`, which take no such lock, the creation of the loser is
  refused with `DekerArrayAlreadyExistsError`; the loser then finds the Array the winner created and
  writes into it the same way, and the refusal goes out only if no Array is found there. Creating an Array or a VArray with primary attributes holds a lock on the directory of
  its symlink, and the files are created in the create-only mode: a second creation of the same
  array raises `DekerArrayAlreadyExistsError` instead of leaving two files for one position.
- The start time of a new Array inside a VArray with a time dimension is computed correctly:
  start + step × Array length × position. The Arrays written by 1.x with the wrong value are found
  and fixed by `client.check_integrity(checks=[IntegrityCheck.arrays], repair=True)`.
- `Flock.acquire` raises `FileNotFoundError` instead of pretending the lock is taken when the file
  does not exist.
- The library does not print to stdout: the integrity report goes to the logger at the error
  level, the statuses at the info level, and the list of locks is returned, not printed.
- A client dropped without `close()` is closed by its finalizer silently; `close()` logs as before.
- Creating a client sets the format of the DEKER™ loggers only; the handlers of the other loggers of the
  application and the root logger keep their formats (before, every handler of the process was
  reformatted and the root logger configured).
- An update of the custom attributes of a `VArray` locks its json file and waits for the previous update
  like a write does; once the lock is taken, the update makes sure it holds the file at the path, which
  the previous update replaced. The creation of the `Arrays` of a `VArray` locks the directory of the json
  file, and the update does not wait for it.
- The errors of the adapters go to the DEKER™ logger, not to the root logger.
- `DekerVSubsetError` says how many Arrays failed and that the others are written, instead of warning
  about corrupted data.

### Fixed

- DEKER™ installs and works on Apple silicon macOS and on Windows: `float128` and `complex256` are taken
  from NumPy only where NumPy provides them, instead of failing at import. These two dtypes are not
  available there, and a collection created with one of them elsewhere cannot be opened there:
  `DekerMetaDataError` says that the dtype is not available on the platform.
- A writer could start writing a file that was still being read: the reader released its lock
  after the header and marked the read with a file created later. The window is gone with the
  marker files.
- Writing to a VArray hung for a minute, and then failed, when any of its Arrays was being read,
  and the readers of the Arrays it had taken got errors for that minute.
- Two processes writing into a new VArray at once could create two files for one position of it,
  and the data of one of them was lost.
- A foreign write marker was taken for an own one when the process id of the writer ended with the
  own one (process 23 accepted the marker of process 5123).
- Reading a VArray with a step collected the result from the wrong cells; an ellipsis in an index
  expanded to one dimension instead of all the missing ones.
- `check_integrity(to_file=True)` wrote the report and then crashed.
- An integer index beyond the axis (`array[10]` on an axis of 10, `array[-11]`) was accepted and read as
  fill values; it raises `DekerIndexError` (an `IndexError`), as NumPy raises `IndexError`.
- A read, a write, a clearing or an update of the attributes of an `Array` or a `VArray` whose file is
  gone raises `DekerInstanceNotExistsError` instead of a raw `FileNotFoundError`; a search by id returns
  `None`, and the iteration over the arrays, the collections and the client skips what disappears
  meanwhile and any collection directory without its metadata file.
- A lock of an `Array` or a `VArray` file taken on a file that another process replaced at the same
  moment is taken again on the file at the path; a file gone at that moment raises
  `DekerInstanceNotExistsError`.
- `Paths.create` makes the directories of an array inside its collection level by level and never makes
  the directory of the collection again: a creation that meets the deletion of its collection raises
  `DekerCollectionNotExistsError`, one that meets its clearing `DekerInstanceNotExistsError`, instead of
  bringing the collection back without its metadata.
- A `VArray` write whose `VArray` is deleted while an `Array` of it is created raises
  `DekerInstanceNotExistsError` (`DekerCollectionNotExistsError` if its collection is deleted); if the
  `VArray` is still there and only an `Array` is gone, the write raises `DekerVSubsetError` with the
  cause. When an `Array` finds its collection deleted, the write raises that
  `DekerCollectionNotExistsError` itself, whatever the other `Arrays` met, through
  `deker-server-adapters` too.
- Small bugs found while bringing the coverage to 100%: the attributes were lost on an update,
  `None` inside attribute tuples was rejected, the errors of an attribute schema with a wrong field
  and of a filter by an invalid id were unreadable.
- An Array, VArray or Collection whose constructor raised (an invalid id, name, schema or attributes)
  printed `Exception ignored while calling deallocator` with an `AttributeError` to stderr when it
  was dropped; it is dropped silently, and only the error of the constructor is left.
- `update_custom_attributes` no longer changes the dictionary it is given: before, it added the other
  attributes of the array to it, so one dictionary used for several arrays carried the attributes of the
  first array over to the others.

### Deprecated

- `Client.clear_locks` is kept for one purpose: to remove the marker files of 1.x once after the
  upgrade. It warns and is removed in 3.0.0, together with the `markers` integrity check and the
  marker values of the lock enums.

### Removed

- The read markers, the write markers of a VArray (the `.varraylock` files), the process token
  and `WriteVarrayLock`.
- `check_integrity(level=...)` and the integrity checker classes of 1.x.
- The unused types `ArrayOffset`, `ArraysCoordinatesWithOffset`, `ArraysInDimension`, `ArraysCoordinates`
  and `Collection.__next__`.
- `from __future__ import annotations` is banned in the package: the validators and the schemas
  read the annotations at runtime.

### Internals and tooling

- The build moved from poetry to uv, the version comes from the git tag; ruff replaces black,
  flake8, isort and pycln, pydoclint replaces darglint; a Makefile with `make ci`,
  `make test-matrix` (every supported Python and 3.15) and `make install-matrix`; pre-commit with
  the type check running in the project environment.
- 100% test coverage is required, every line by a test of its own module; the tests run in random
  order and do not depend on it; hung tests fail by the `pytest-timeout` plugin instead of hanging
  the run; the nested functions of `VSubset` became methods.
- The CI workflows (deker-actions) run `make check` and `make coverage` on every supported Python,
  build the wheel along with the source distribution and publish the versioned documentation.

## [1.2.0] - 2026-11-11

### Added

- Python 3.13 and 3.14 are supported.
- NumPy 2 is supported (`numpy>=1.26,<3`). `DTypeEnum` keeps all its member names: the NumPy
  aliases removed in NumPy 2 (`cfloat`, `complex_`, `longfloat` and so on) map to their canonical
  types, so existing schemas keep working.

### Changed

- The dependency ranges are widened to the current majors: `attrs>=23.1,<27`, `psutil>=5.9.5,<8`,
  `xarray>=2024.6.0`; the dev and docs tooling is updated.
- CI runs the tests on every supported Python.
- Documentation: the installation requirements and the dtype table are updated.

### Removed

- Python 3.9. Pin `deker<1.2` to stay on it.

## [1.1.7] - 2024-07-03

### Added

- `Client(skip_collection_create_memory_check=True)` skips the memory check when a collection is
  created; the check moved from the collection to the adapter.

### Changed

- `deker-local-adapters>=1.1.2`.

## [1.1.6] - 2024-05-08

### Changed

- `DekerVSubsetError` is an exception group (`DekerExceptionGroup`): the errors of the threads
  writing a VArray are collected and reported together.
- The primary and custom attributes keep the order of the schema (`make_ordered_dict`), and the
  attribute values are serialised in one place.
- The adapters' `create` methods return nothing anymore; `CreateArrayLock` is removed.

### Fixed

- The attributes were invoked wrongly when an array was created from its metadata.

## [1.1.5] - 2024-04-03

### Fixed

- A lock on a file that did not exist yet.
- The log messages were duplicated: the DEKER™ logger does not propagate to the root logger
  anymore, and the `DEKER_LOGLEVEL` environment variable is not read.

## [1.1.4] - 2024-03-05

### Fixed

- Two different arrays could get the same id: the ids are `uuid4` instead of `uuid5`.
- The integrity checker.

## [1.1.3] - 2023-12-29

### Added

- Unsigned integer dtypes; NumPy type aliases in `DTypeEnum`.

### Changed

- `WriteVarrayLock` does not lock the metadata file anymore; the locks of the Arrays of
  intersecting VArray subsets are handled correctly.
- A clearer `DekerMemoryError` message.
- The documentation is extended.

### Fixed

- The locks of `WriteVarrayLock` and `CreateArrayLock`.
- The maximum of the NumPy integer types.

## [1.1.2] - 2023-11-20

### Added

- `create()` accepts the id of the Array or the VArray to create.
- A URI may list several servers (`http://host1,host2,host3`): the cluster mode of the server
  adapters.
- `memory_limit` accepts a plain number of bytes.

### Fixed

- An empty attributes schema raised a wrong error.
- The validation of a collection and of the custom attributes moved to dedicated methods.

## [1.1.1] - 2023-08-31

### Fixed

- The close of the client, the factory and the executor tolerate a partially constructed object.
- The rounding of the scaled dimension values is taken from the step, not from the start value.
- The error classes are defined for every failure of the client.

## [1.1.0] - 2023-08-18

### Added

- `VArraySchema(arrays_shape=...)`: the shape of the Arrays a VArray is split into, as an
  alternative to `vgrid`.
- `Client.create_collection_from_dict`.

### Changed

- `BaseArray._create_from_meta` replaces `create_array_from_meta`; the grid splitters are
  validated by `VArraySchema` only; `SchemaTypeEnum` moved to `deker.schemas`.
- The documentation is restructured; all the configuration lives in `pyproject.toml`; the CI
  workflows moved to deker-actions.

## [1.0.0] - 2023-08-01

The pilot release of DEKER™.

[2.0.0]: https://github.com/openweathermap/deker/compare/v1.2.0...v2.0.0
[1.2.0]: https://github.com/openweathermap/deker/compare/v1.1.7...v1.2.0
[1.1.7]: https://github.com/openweathermap/deker/compare/v1.1.6...v1.1.7
[1.1.6]: https://github.com/openweathermap/deker/compare/v1.1.5...v1.1.6
[1.1.5]: https://github.com/openweathermap/deker/compare/v1.1.4...v1.1.5
[1.1.4]: https://github.com/openweathermap/deker/compare/v1.1.3...v1.1.4
[1.1.3]: https://github.com/openweathermap/deker/compare/v1.1.2...v1.1.3
[1.1.2]: https://github.com/openweathermap/deker/compare/v1.1.1...v1.1.2
[1.1.1]: https://github.com/openweathermap/deker/compare/v1.1.0...v1.1.1
[1.1.0]: https://github.com/openweathermap/deker/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/openweathermap/deker/releases/tag/v1.0.0
