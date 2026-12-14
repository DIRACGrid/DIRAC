.. _cpu_power:

=========================================
CPU power: units and terminology
=========================================

How DIRAC sizes, matches, and accounts for CPU consumption of jobs on worker nodes: the units, the
terms, and what each knob controls. See :ref:`allocated time management <allocated_time>` for how the
CPU budget is spent.

Language
========

.. glossary::

   CPU power
      The speed of a worker node (or slot) expressed as a benchmark score, used to convert
      wall-clock seconds into CPU work and back.
      *Avoid:* "CPU power value", "benchmark factor" (unqualified)

   CPU work
      Wall-clock seconds multiplied by CPU power; the unit in which the pilot slot budget is
      expressed and spent.
      *Avoid:* "normalized time", "HS06 seconds" (ambiguous once the unit is switchable)

   HS06
      The legacy WLCG benchmark unit (HEP-SPEC06), the reference scale for CPU power in DIRAC.
      *Avoid:* "HEPSPEC06"

   HS23
      HEPScore23, the current WLCG benchmark unit since April 2023, normalized 1:1 with HS06 on the
      reference machine.
      *Avoid:* "HEPScore23" (when referring to the unit)

   HS23 score
      The per-node benchmark figure published in the HEPiX HS23 table; the per-logical-core value is
      ``Score/Ncores`` of the row matching the node's CPU model and SMT state.
      *Avoid:* "HS23 factor", "HS23 benchmark result" (unqualified)

   DB12
      DIRAC Benchmark 12, the lightweight pure-Python benchmark run at pilot bootstrap, approximating
      HS06.
      *Avoid:* "DB12 score" (when the HS23 score is meant)

   DB16
      Not a benchmark of its own: DB12 multiplied by a fixed factor (determined by LHCb in 2016),
      which is the internal unit in which LHCb event budgets (CPUe) are expressed.
      *Avoid:* "DB16-seconds per event" (in glossary context)

   Normalization unit
      Which benchmark scales (DB12, HS23, or both) are recorded and used on a site, expressed as an
      ordered list in which the first entry is the active one; chosen by administrator policy,
      globally for the setup.
      *Avoid:* "benchmark mode", "normalization mode"

Provenance vs policy
====================

.. glossary::

   Provenance
      The per-node record of what actually produced a node's CPU power: the HS23 table or the DB12
      fallback. A fact decided at pilot runtime, not by configuration.
      *Avoid:* "source tag" (ambiguous), "normalization source" (unqualified)

   Source policy
      The administrator-controlled settings that decide which provenance is preferred and whether
      DB12 also runs. Lives in configuration; one value per setup, not per node.
      *Avoid:* "provenance" (when the policy is meant)

   Fallback
      The DB12 measurement used when the HS23 table cannot be fetched or the node's model has no
      matching row.
      *Avoid:* "default normalization"

Configuration
=============

What the pilot records at bootstrap, and which value the consumers use, is governed by a single
setup-global option; there is no per-site override.

``Operations/JobScheduling/CPUNormalizationUnit`` is an **ordered list**, ``["DB12"]`` by default:

- **membership**: every unit in the list is recorded and published as job parameters (DB12 measured,
  HS23 looked up in the table bundled with DIRACCommon);
- **order**: the first entry is the *active* unit, the one the consumers honor. ``["DB12"]`` (the
  default) is pure legacy behaviour; ``["HS23", "DB12"]`` records both with HS23 active;
  ``["DB12", "HS23"]`` records both with DB12 active.

When the active unit is HS23 and the node's CPU model has no matching entry in the bundled table (e.g.
brand-new hardware), DB12 is measured anyway as fallback, and the provenance records it.

The pilot writes the results to the local configuration:

``/LocalSite/CPUNormalizationFactor``
  the DB12-based CPU power, as before

``/LocalSite/CPUNormalizationFactorHS23``
  the per-core HS23 score of the node, from the bundled table

``/LocalSite/CPUNormalizationSource``
  the provenance of the active unit's value: ``HS23table`` or ``DB12``

.. note::

   In this first iteration nothing consumes the HS23 value: with the default ``["DB12"]`` the
   behaviour is unchanged. Sites should not put HS23 first until the consumers honor it -- see
   ``docs/adr/0001-hs23-cpu-power-from-hepix-table.md``.
