.. SPDX-FileCopyrightText: 2021-2023 Constantine Evans <qslib@mb.costi.net>
..
.. SPDX-License-Identifier: EUPL-1.2

.. currentmodule:: qslib

Experiments
===========

Defining new experiments
------------------------

.. autosummary::
   Experiment


Protocols
^^^^^^^^^

A basic :class:`Protocol` is generally made up of :class:`Stage` s, which are made up of :class:`Step` s.
These are often compatible with AB's software.

.. autosummary::
   Protocol
   Stage
   Step

.. note::
   Protocol equality comparison excludes the protocol name.

.. _protocol-names:

Protocol names
""""""""""""""

*LLM-written (Claude Opus 5.5)*

The instrument stores each protocol in a variable named after it, and reads
number-like and boolean-like run arguments as numbers and booleans.  A protocol
that is to be run must therefore have a name that:

- contains only ASCII letters, digits, ``_`` and ``-``;
- does not start with ``-``;
- is at most 128 bytes long in UTF-8;
- is not a number, other than a plain whole number such as ``123`` (so not
  ``0123``, ``1e5``, ``inf`` or ``nan``); and
- is not ``true``, ``false``, ``yes``, ``no``, ``on`` or ``off``, in any case.

:meth:`Machine.define_protocol` and :meth:`Experiment.run` raise
:class:`ValueError` for other names, and qslib-server applies the same check.
Protocols with such names can still be created, saved and loaded, and
:meth:`Protocol.validate` warns about them.
:func:`qslib.protocol.check_runnable_protocol_name` applies the check on its own.

There are also some convenience commands to construct often-used stages:

.. autosummary::
   Stage.stepped_ramp
   Stage.hold_at

While the parameters for these classes default to seconds and degrees Celsius, when using numbers as input, they also use the
pint library to accept strings (or pint Quantity objects).  Thus, you can use :code:`"1 hr"` or :code:`"1 hour"` instead of :code:`3600`,
or :code:`"59 °C"` or :code:`"59 degC"` for a temperature.  Note that for temperature increments, pint distinguishes between a temperature
change and absolute temperature unit, so you would need to use, for example :code:`"-1 delta_degC"`.

QSLib also supports custom steps, which can contain arbitrary SCPI commands.  For common commands, it also
includes classes that allow more convenient use:

.. autosummary::
   CustomStep
   protocol.Exposure
   protocol.Hold
   protocol.Ramp
   protocol.HACFILT
   protocol.HoldAndCollect
   scpi_commands.SCPICommand

Once created, there are several useful methods:

.. autosummary::
   Protocol.info
   Protocol.plot_protocol
   Protocol.dataframe
   Protocol.estimate_timeline
   Protocol.all_times
   Protocol.all_filters
   Protocol.check_compatible
   Protocol.copy

``Protocol.dataframe`` is a legacy nominal view that assumes a fixed
1.6 °C/s ramp.  It is useful for plotting the programmed protocol, but it is
not an instrument runtime estimate.  For runtime prediction, create a
:class:`~qslib.timing.TimingProfile` and use :meth:`Protocol.estimate_timeline`; its
:class:`~qslib.timing.ProtocolTimeline` keeps thermal steps and optical acquisitions in
separate DataFrames.

.. autosummary::
   TimingProfile
   OpticsTiming
   ProtocolTimeline

Plates
^^^^^^

.. autosummary::
   PlateSetup

.. note::
   PlateSetup and Sample equality comparison excludes auto-generated identifiers like SP_UUID.

Loading and saving existing experiments
---------------------------------------

Loading
^^^^^^^

.. autosummary::
   Experiment.from_file
   Experiment.from_machine
   Experiment.from_running
   Experiment.from_uncollected
   Experiment.from_machine_storage
   Experiment.latest_from_machine
   Experiment.sync_from_machine

Saving
^^^^^^

.. autosummary::
   Experiment.save_file

Information, data access and plotting
-------------------------------------

Information
^^^^^^^^^^^

.. autosummary::
   Experiment.name
   Experiment.get_status
   Experiment.createdtime
   Experiment.activestarttime
   Experiment.runstarttime
   Experiment.activeendtime
   Experiment.runendtime
   Experiment.all_filters
   Experiment.sample_wells
   Experiment.info
   Experiment.info_html


Data
^^^^

.. autosummary::
   Experiment.filter_data
   Experiment.filter_data_polars
   Experiment.temperatures

Plotting
^^^^^^^^

.. autosummary::
   Experiment.plot_anneal_melt
   Experiment.plot_over_time
   Experiment.plot_over_time_altair
   Experiment.plot_protocol
   Experiment.plot_temperatures


Normalization
^^^^^^^^^^^^^

.. autosummary::
   NormToMeanPerWell
   NormToMaxPerWell
   NormRaw


Running and controlling experiments
-----------------------------------

.. autosummary::
   Experiment.run
   Experiment.change_protocol
   Experiment.change_plate_setup
   Experiment.pause_now
   Experiment.resume
   Experiment.stop
   Experiment.abort
