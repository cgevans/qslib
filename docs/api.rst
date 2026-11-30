.. SPDX-FileCopyrightText: 2021-2026 Constantine Evans <qslib@mb.costi.net>
..
.. SPDX-License-Identifier: EUPL-1.2

API reference
=============

Experiments
-----------

.. automodule:: qslib.experiment
   :members:
   :show-inheritance:

Machines
--------

.. automodule:: qslib.machine
   :members:
   :show-inheritance:

Protocols
---------

.. automodule:: qslib.protocol
   :members:
   :show-inheritance:

Shared types
------------

*LLM-written (Claude Opus 5.5).*

These classes are defined in qslib's compiled extension and used across the
modules above.

.. autoclass:: qslib.AccessLevel
   :members:

.. autoclass:: qslib.RunStatus
   :members:

.. autoclass:: qslib.MachineStatus
   :members:

.. autoclass:: qslib.data.FilterSet
   :members:

.. autoclass:: qslib.machine.ErrorLogEntry
   :members:

.. autoclass:: qslib.machine.QSConnection
   :members:

.. autoclass:: qslib.StatusLedColor
   :members:

.. autoclass:: qslib.StatusLedMode
   :members:

.. autoclass:: qslib.StatusLedState
   :members:

.. autoclass:: qslib.StatusLedSet
   :members:

.. autoexception:: qslib.machine.CommandResponseError

.. autoexception:: qslib.CommandError

.. autoexception:: qslib.machine.DisconnectedBeforeResponse

Timing
------

.. automodule:: qslib.timing
   :members:
   :show-inheritance:

.. automodule:: qslib._timing_calibration
   :members:

Plate setup
-----------

.. automodule:: qslib.plate_setup
   :members:
   :show-inheritance:

.. autoclass:: qslib.plate_setup.Sample

Data and processors
-------------------

.. automodule:: qslib.data
   :members:
   :show-inheritance:

.. automodule:: qslib.processors
   :members:
   :show-inheritance:

SCPI commands
-------------

.. automodule:: qslib.scpi_commands
   :members:
   :show-inheritance:

HTTP client
-----------

.. automodule:: qslib.server
   :members:
   :show-inheritance:
