Developing with fsspec
----------------------

Whereas the majority of the documentation describes the use of ``fsspec``
from the end-user's point of view, ``fsspec`` is used by many libraries
as the primary/only interface to file operations.

Clients of the library
~~~~~~~~~~~~~~~~~~~~~~

The most common entrance point for libraries which wish to rely on ``fsspec``
will be ``open`` or ``open_files``, as a way of generating an object compatible
with the python file interface. This actually produces an ``OpenFile`` instance,
which can be serialised across a network, and resources are only engaged when
entering a context, e.g.

.. code-block:: python

    with fsspec.open("protocol://path", 'rb', param=value) as f:
        process_file(f)

Note the backend-specific parameters that can be passed in this call.

In cases where the caller wants to control the context directly, they can use the
``open`` method of the ``OpenFile``, or get the filesystem object directly,
skipping the ``OpenFile`` route. Both routes support text encoding and compression.
When using ``OpenFile.open()`` without a context,
keep the ``OpenFile`` instance and call its ``close()`` method to close all
underlying files, including any compression and text wrappers. Closing only the
returned wrapper may leave the underlying file open. Use ``try``/``finally`` so
cleanup also runs if processing raises an exception.

.. code-block:: python

    # OpenFile route
    of = fsspec.open("protocol://path", 'rb', param=value)
    f = of.open()
    try:
        process_file(f)
    finally:
        of.close()

    # filesystem class route, context
    fs = fsspec.filesystem("protocol", param=value)
    with fs.open("path", "rb") as f:
        process_file(f)

    # filesystem class route, explicit close
    fs = fsspec.filesystem("protocol", param=value)
    f = fs.open("path", "rb")
    try:
        process_file(f)
    finally:
        f.close()

Implementing a backend
~~~~~~~~~~~~~~~~~~~~~~

The class ``AbstractFileSystem`` provides a template of the methods
that a potential implementation should supply, as well as default
implementation of functionality that depends on these. Methods that
*could* be implemented are marked with ``NotImplementedError`` or
``pass`` (the latter specifically for directory operations that might
not be required for some backends where directories are emulated.

Note that not all of the methods need to be implemented: for example,
some implementations may be read-only, in which case things like ``pipe``,
``put``, ``touch``, ``rm``, etc., can be left as not-implemented
(or you might implement them and raise PermissionError, OSError 30 or some
read-only exception).

We may eventually refactor ``AbstractFileSystem`` to split the default implementation,
the set of methods that you might implement in a new backend, and the
documented end-user API.

In order to register a new backend with fsspec, new backends should register
themselves using the `entry_points <https://setuptools.readthedocs.io/en/latest/userguide/quickstart.html#entry-points-and-automatic-script-creation>`_
facility from setuptools. In particular, if you want to register a new
filesystem protocol ``myfs`` which is provided by the ``MyFS`` class in
the ``myfs`` package, add the following to your ``setup.py``:

.. code-block:: python

    setuptools.setup(
        ...
        entry_points={
            'fsspec.specs': [
                'myfs=myfs.MyFS',
            ],
        },
        ...
    )


Alternatively, the previous method of registering a new backend can be used.
That is, new backends must register themselves on import
(``register_implementation``) or post a PR to the ``fsspec`` repo
asking to be included in ``fsspec.registry.known_implementations``.

Backend storage options
~~~~~~~~~~~~~~~~~~~~~~~

Use the filesystem class to inspect its options before opening a connection.
For example, a form can display the default FTP port and mark the host as
required without contacting a server.

.. code-block:: python

    from dataclasses import MISSING, fields
    import fsspec

    cls = fsspec.get_filesystem_class("ftp")
    model = cls.storage_options_type
    options = {field.name: field for field in fields(model)}
    assert options["host"].default is MISSING
    assert options["port"].default == 21

    kwargs = {"host": "example.org", "tls": True}
    model(**kwargs)  # check required and unexpected keyword names

The bundled filesystems use keyword-only dataclasses. Their annotations
describe expected values. Standard dataclasses do not check value types.
The filesystem constructor still checks combinations of options and may
resolve defaults from configuration, a URL or the environment.

Pass the original keywords to the filesystem as usual. Expanding all model
defaults into the call could override configured values. Shared fsspec
arguments such as ``max_paths`` and arbitrary arguments forwarded to a client
library are outside the model. The instance's ``storage_options`` dictionary
still records the keyword arguments used to reconstruct it. Both models and
dictionaries can contain credentials.

To publish options for a backend, set ``storage_options_type`` on its class.

.. code-block:: python

    from dataclasses import dataclass
    from fsspec import AbstractFileSystem

    @dataclass(frozen=True, kw_only=True)
    class ExampleFileSystemOptions:
        host: str
        port: int = 9000

    class ExampleFileSystem(AbstractFileSystem):
        storage_options_type = ExampleFileSystemOptions

        def __init__(self, host, port=9000, **kwargs):
            super().__init__(**kwargs)
            self.host = host
            self.port = port

A backend can use its own model, such as a Pydantic class, and validate
options in its constructor. The default ``None`` means the backend supplies
no model. A model with no fields means the backend takes no specific options.
If a subclass changes the options it accepts, override the inherited model
or set it to ``None``. For third-party implementations, use
``getattr(cls, "storage_options_type", None)`` and check the model type
before using dataclass-specific utilities.

Implementing async
~~~~~~~~~~~~~~~~~~

Starting in version 0.7.5, we provide async operations for some methods
of some implementations. Async support in storage implementations is
optional. Special considerations are required for async
development, see :doc:`async`.

Developing the library
~~~~~~~~~~~~~~~~~~~~~~

The following can be used to install ``fsspec`` in development mode

.. code-block::

   git clone https://github.com/fsspec/filesystem_spec
   cd filesystem_spec
   pip install -e .[dev,doc,test]

A number of additional dependencies are required to run tests in full, see "ci/environment*.yml", as
well as Docker. Most implementation-specific tests should skip if their requirements are
not met.

Development happens by submitting pull requests (PRs) on github.
This repo uses Ruff for Python linting and formatting. Run ``ruff check fsspec``
and ``ruff format --check fsspec`` from the repository root to check your changes.
Run ``ruff format fsspec`` to apply formatting. You may wish to install
the project's commit hooks with ``pre-commit install --install-hooks``, as
linting is done as part of the CI. Run ``pre-commit run --all-files`` to run all
configured hooks without making a commit.

Docs use sphinx and the numpy docstring style. Please add an entry to the changelog
along with any PR.

.. raw:: html

    <script data-goatcounter="https://fsspec.goatcounter.com/count"
        async src="//gc.zgo.at/count.js"></script>
