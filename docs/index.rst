.. SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>
..
.. SPDX-License-Identifier: EUPL-1.2

qslib |version|
===============


.. currentmodule:: qslib

Introduction
------------

*LLM-written*

QSLib creates, runs, and processes experiments on Applied Biosystems
QuantStudio qPCR machines. It is primarily intended for non-qPCR uses such as
DNA computing and molecular programming.

The project provides:

- the ``qslib`` command for machine control, file inspection, and export;
- a Python API for experiments, protocols, plotting, and machine control; and
- ``qs-monitor`` for durable InfluxDB collection and Matrix notifications.

Basic use within Python
-----------------------

*LLM-written*

The main types are :class:`Experiment`, :class:`Machine`,
:class:`PlateSetup`, and :class:`Protocol`. Automatic calls open a connection,
select the required access level, and disconnect afterward. A host name can be
used directly when no password or extra connection settings are needed:

.. code-block:: python

   experiment.run("example-qs5")
   loaded = Experiment.from_machine("example-qs5", "my-experiment")
   Machine("example-qs5").drawer_open()

Documentation contents
----------------------

.. toctree::
    tutorial
    experiments
    machines
    commandline
    monitor
    server
    setup

.. toctree::
   :maxdepth: 3

   API Reference <api>

.. toctree::
   :maxdepth: 2

   changelog
   License <license>
   authors


Indices and tables
------------------

* :ref:`genindex`
* :ref:`modindex`
* :ref:`search`
