# Notes for contributors and coding agents

*Written by Claude Opus 5.5, for Constantine Evans.*

## Access levels and roles are not a security boundary

qslib, qslib-server and qs-monitor use the instrument's access levels
(Observer, Controller, Administrator) and qslib-server's token roles to prevent
inadvertent actions by honest users: starting a run by mistake, opening the
drawer during a run, overwriting files. They are not meant to secure an
instrument against a malicious user.

Anyone who can reach an instrument through this software can obtain full
access, including a root shell, if they want to. The instrument's own
authentication cannot prevent this (see "Security Considerations" in
`docs/setup.rst`), and qslib does not try to. In particular:

- Do not add code to stop a lower access level or role from escalating through
  instrument features such as shell escapes, macros, nested commands or
  `ACCess` changes. Such guards add complexity without providing security.
- Do design checks so that ordinary use at a given level cannot do something
  the user did not intend at that level.
- Network isolation of the instruments is where security belongs, and is the
  operator's responsibility.
