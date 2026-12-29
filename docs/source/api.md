# API

```{eval-rst}
.. currentmodule:: pytask_parallel

.. autoclass:: ParallelBackend
.. autoclass:: ParallelBackendRegistry
   :members:
.. autoclass:: WorkerType
.. autodata:: registry

   An instantiated :class:`~pytask_parallel.ParallelBackendRegistry` to register or
   overwrite parallel backends.

```

## Environment management

```{eval-rst}
.. automodule:: pytask_parallel.environments.management
   :members:
   :no-undoc-members:
```

The management functions and result dataclasses are also re-exported from
`pytask_parallel.environments`. See {doc}`environment_provisioning` for the
corresponding `pytask env` command line workflows, dry runs, diagnostics and garbage
collection safety guarantees.
