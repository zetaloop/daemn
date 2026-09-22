# Platform and lifecycle details

## Names

Ordinary local users in the same native namespace share service names and can connect to each other's endpoints.

| Platform | Namespace | Transport |
|---|---|---|
| macOS | Mach bootstrap domain | Unix socket pair transferred through fileport |
| Linux | Network namespace | Abstract Unix stream |
| Windows | Local named-pipe namespace | Overlapped byte-mode pipe |

macOS user and GUI domains share Mach names for the same account; accounts ordinarily have separate domains. Linux containers may have separate network namespaces. Native naming limits and access policies apply.

## Connections

Dropping a listener leaves accepted streams usable. On Windows, existing pipe instances can keep the name occupied until their handles close.

Split halves share ownership: dropping either half leaves the other usable, and the last owner releases the connection. `shutdown()` ends both directions and wakes blocked I/O.

## Startup

The service opens its listener when ready to communicate. `connect_or_spawn` reserves `daemn.<name>` while starting the command. Only the initiating caller polls for the service; other callers wait for the temporary listener to close, then attempt one service connection.

If the initiating caller exits during initialization, its reservation is released and a later call may start another process.
