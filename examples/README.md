# Bridge configuration examples

Complete, ready-to-edit bridge configuration templates for the MEDRE LXMF
adapter. Copy a file, replace the placeholder hosts, rooms, channels, and
identifiers with your own values, and run `medre config check` and
`medre routes plan` on the result. The templates contain no secrets: keep
credentials and account material out of YAML, and supply them through the
environment overrides or guided setup commands described in the
[setup guide](../docs/setup.md). The SimpleX Chat templates already set the
longer `adapter_start_timeout_seconds` that its native startup needs.

## Choosing a template

- Bridge two radio or off-grid transports directly: the mesh pairings below
  connect LXMF over Reticulum with Meshtastic, MeshCore, or the Bitchat
  nearby mesh.
- Bridge LXMF into a privacy-focused chat network: the FOSS chat pairings
  connect the same LXMF relay with Matrix, XMPP, Chatmail, or SimpleX Chat.
- Bridge several transports through one runtime: the multi-adapter templates
  show every pairwise route a larger deployment needs and work as reference
  material when composing your own file.

Prepare each transport first with its own guide. This adapter's
[setup guide](../docs/setup.md) and [README](../README.md) cover Reticulum,
identity handling, and network stamps, and the partner transports are
documented in MEDRE's
[transport setup guides](https://github.com/jeremiah-k/medre/blob/main/docs/ops/transport-setup/README.md)
and in the partner adapter repositories
([meshtastic](https://github.com/jeremiah-k/medre-adapter-meshtastic),
[meshcore](https://github.com/jeremiah-k/medre-adapter-meshcore),
[bitchat](https://github.com/jeremiah-k/medre-adapter-bitchat),
[matrix](https://github.com/jeremiah-k/medre-adapter-matrix),
[xmpp](https://github.com/jeremiah-k/medre-adapter-xmpp),
[chatmail](https://github.com/jeremiah-k/medre-adapter-chatmail),
[simplexchat](https://github.com/jeremiah-k/medre-adapter-simplexchat)).

## Mesh and off-grid pairings

| Template                                     | Adapters         | Purpose                                                                   |
| -------------------------------------------- | ---------------- | ------------------------------------------------------------------------- |
| [meshtastic-lxmf.yaml](meshtastic-lxmf.yaml) | Meshtastic, LXMF | Carry radio traffic between a Meshtastic node and LXMF over Reticulum.    |
| [meshcore-lxmf.yaml](meshcore-lxmf.yaml)     | MeshCore, LXMF   | Relay a MeshCore radio channel into LXMF.                                 |
| [bitchat-lxmf.yaml](bitchat-lxmf.yaml)       | Bitchat, LXMF    | Exchange short messages between the Bitchat mesh and LXMF over Reticulum. |

## Privacy and FOSS chat pairings

| Template                                       | Adapters           | Purpose                                   |
| ---------------------------------------------- | ------------------ | ----------------------------------------- |
| [matrix-lxmf.yaml](matrix-lxmf.yaml)           | Matrix, LXMF       | Carry a Matrix room into LXMF.            |
| [lxmf-xmpp.yaml](lxmf-xmpp.yaml)               | LXMF, XMPP         | Bridge an XMPP multi-user chat with LXMF. |
| [lxmf-chatmail.yaml](lxmf-chatmail.yaml)       | LXMF, Chatmail     | Bridge a Chatmail chat with LXMF.         |
| [lxmf-simplexchat.yaml](lxmf-simplexchat.yaml) | LXMF, SimpleX Chat | Bridge a SimpleX Chat group with LXMF.    |

## Multi-adapter reference templates

| Template                                                                                     | Adapters                                    | Purpose                                                                   |
| -------------------------------------------------------------------------------------------- | ------------------------------------------- | ------------------------------------------------------------------------- |
| [meshtastic-meshcore-lxmf.yaml](meshtastic-meshcore-lxmf.yaml)                               | Meshtastic, MeshCore, LXMF                  | Connect two radio networks and LXMF in one runtime.                       |
| [meshtastic-meshcore-bitchat-lxmf.yaml](meshtastic-meshcore-bitchat-lxmf.yaml)               | Meshtastic, MeshCore, Bitchat, LXMF         | Join two radio networks, the Bitchat mesh, and LXMF in one fabric.        |
| [matrix-meshtastic-meshcore-bitchat-lxmf.yaml](matrix-meshtastic-meshcore-bitchat-lxmf.yaml) | Matrix, Meshtastic, MeshCore, Bitchat, LXMF | Bridge a Matrix room with two radio networks, the Bitchat mesh, and LXMF. |

## Adapter notes

- LXMF templates set `storage_path` to a placeholder directory. MEDRE persists
  its LXMF identity and router state there, so point it at a private directory
  and keep it across restarts; the
  [setup guide](../docs/setup.md) covers identity handling and first-contact
  timing.
- Bitchat runs on a Linux host with BlueZ through the temporary LitChat 0.2.0
  headless backend while native support is in development; see the
  [Bitchat backend guide](https://github.com/jeremiah-k/medre-adapter-bitchat/blob/main/docs/BACKEND.md)
  for the release binary and its verification steps.
- Matrix templates use plaintext rooms for simplicity. For an encrypted room,
  set `encryption_mode: e2ee_required` on the Matrix connection as the
  [Matrix setup guide](https://github.com/jeremiah-k/medre-adapter-matrix/blob/main/docs/setup.md)
  describes.
