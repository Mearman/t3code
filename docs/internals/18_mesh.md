# Mesh: discovery, trust and routes

Machines running T3 Code should find one another on any network they share, connect over the best
route they have, go through another machine when there is no direct route, and move when networks
change. None of it may depend on Tailscale, a VPN or any particular network: a Tailscale interface
is one more set of addresses. And a machine that is heard is never thereby trusted. This page
records the decisions; [`packages/shared/src/mesh`](../../packages/shared/src/mesh) and
[`apps/server/src/mesh`](../../apps/server/src/mesh) hold the code.

## Identity

Each environment has a mesh identity key (Ed25519), separate from its T3 Connect relay key so that
rotating or losing one leaves the other. It lives in the server's secret store, and the descriptor
names its public half as `meshIdentityKey`. Its fingerprint (160 bits of SHA-256, grouped base32) is
what people compare; `t3 environment discovered` prints the machine's own. Every signed statement
(presence, identity proof, static key certificate, initiator hello) has its own signing context,
so a signature for one never verifies as another.

## Discovery

- **LAN multicast, no external service.** Each server sends a signed presence statement to an IPv4
  Local Scope group (RFC 2365) and to an IPv6 link-local group (`ff02`) on its own UDP port, with
  TTL and hop limit 1, on every real interface, by the one definition direct endpoints share: no
  container or VM network, peer-to-peer radio link such as `awdl`, isolated Linux bridge, bridge
  port (the bridge carries the link's address) or Windows host-only adapter, and no tunnel's IPv6
  addresses, at a fixed interval and at once when its interfaces change. The two families have their
  own sockets, so a network with no IPv4 is discovered over IPv6 and the reverse. IPv6 is joined
  once per interface by scope (the interface name, or its index on Windows, where the socket layer
  reads a name as scope zero) and sent from that interface's link-local address, never one per
  address, since several IPv6 senders on one link would each replace the last announcement heard;
  IPv4 has one sender per subnet of an interface, from an address in it, because a peer reads an
  announcement only from a source on its own subnet. A tunnel is any interface with no hardware
  address or a tunnel name (`utun`, `tun`, `tailscale`, `wg` and the like), on every platform. Every
  tunnel carries an IPv6 link-local address that names no network, so IPv6 on it takes no sender,
  join or source zone. Its IPv4 addresses are kept: one is configured on purpose, and a tailnet is
  one more set of addresses. VPNs that present a virtual Ethernet adapter with a hardware address
  and a generic name (Windows TAP, AnyConnect, GlobalProtect) are not recognised, and ZeroTier
  (`zt*`) is skipped by name, which is only right on Linux: macOS names it `feth*` and Windows
  "ZeroTier One", where it is treated as a LAN. On start it first sends a query, which others answer
  (at most once per spacing) so it fills its list without waiting an interval. Group memberships are
  tracked in a ledger, because a leave by an address that no longer resolves can take another
  interface's membership (libuv's `if_nametoindex` returns 0 for it, so Linux reads the zone as
  scope zero for IPv6, and macOS matches the group on a null interface for IPv4). After any leave
  every membership still wanted is rejoined, a join the interface already holds counts as joined,
  and a missing one is retried at the next poll. On Windows the scope is the interface index,
  because libuv reads a name as scope zero. A one-off probe on a GitHub-hosted Windows runner
  (Mearman/t3code#63 holds the record) showed that only the loopback pseudo-interface reports an
  all-zero hardware address, that tunnel adapters such as 6to4, IP-HTTPS and Teredo are absent from
  `os.networkInterfaces()`, so the no-hardware-address rule filters nothing beyond loopback there,
  and that on each link-local adapter a socket joined `ff02::5433`, sent to it, heard its own
  datagram and left it, with the scope spelt as name, index or absent, while a second leave of the
  same membership fails with `EADDRNOTAVAIL`. That was one socket talking to itself on virtual
  adapters, so delivery between two hosts, physical adapters, and third-party VPN adapters that
  carry a hardware address have not been exercised on Windows (#92, #93).
- **Why not mDNS.** DNS-SD on 5353 shares a port with the system responder (mDNSResponder, avahi),
  whose coexistence with a userland responder is unproven, and not every host runs avahi. A group
  and port of our own need no dependency and no daemon. Browsers cannot listen at all; they learn
  machines from their server's `peerLinks.discovered`.
- **A statement proves key possession, nothing more.** It carries the environment id, label and
  addresses, valid for 90 seconds, signed by the identity key it names. Tampered, expired,
  foreign-protocol or unprintable statements are dropped; the label and addresses are checked with
  the same schemas the listing stores, so whatever verifies can be listed. Two machines claiming
  one id show as two entries with two fingerprints.
- **What it discloses.** Once opted in, the machine announces on every real interface it is on,
  public Wi-Fi included: its label (usually the host name), its environment id, its identity key
  and the addresses on that network. The id and key are stable, so anyone who hears them can
  recognise the machine on every network it joins. That is why discovery is a separate opt-in
  (`meshDiscoveryEnabled`) on top of linked environments, with managed policy letting remote
  clients in. Each interface announces only addresses it holds, an exact match and never a
  prefix: an address a router advertisement or a DHCP netmask merely places in range of the
  interface is not announced on it, and neither is a host name or an address on another network
  such as a tailnet. A link-local address still in duplicate-address detection is retried at the
  next poll.
- **What it accepts.** Only datagrams from a private, link-local or loopback IPv4 source, or a
  link-local or unique-local IPv6 source, on one of this machine's subnets are read. fe80::/64 is
  the same on every link, so an IPv6 link-local source also has to arrive in the zone of an
  interface that holds its prefix, and one with no zone is dropped. Global and loopback IPv6 sources
  are dropped. The filter runs before a datagram takes a slot in the receive queue, so a flood from
  anywhere else is dropped unread and cannot push genuine ones out. What is heard is capped in total
  and per source address; a full list refuses newcomers rather than evicting live entries, so one
  sender cannot push real machines out. The per-source cap counts environments, so a host running
  more of them than the cap has the rest refused
  ([#75](https://github.com/Mearman/t3code/issues/75)). A sender that forges many source addresses
  on the subnet can fill the list, and by re-announcing within the time-to-live keep it full and
  refuse real newcomers for as long as it keeps sending; machines already listed stay. The list is
  saved to the state directory at most once per spacing plus at each sweep, so `t3 environment`
  lists it without a running server and a flood costs bounded memory and writes.
- **Where it runs.** The socket is bound only while discovery is on. Turning it off closes the
  socket and forgets what was heard; a port another program holds, on either family, leaves
  discovery off, logged, and retried at the next interval, never the server down. A host with no
  IPv6 stack carries on with IPv4 alone. The `meshDiscovery` capability says the server can do this,
  so clients can offer the switch; the setting says whether it is on.
- **Announced IPv6 addresses.** The addresses announced are those the server's direct endpoints
  list. For IPv6 those are the unique-local addresses (`fc00::/7`) an eligible interface holds,
  listed when the server is bound to `::` or to that address in any spelling, since an IPv4 wildcard
  socket takes no IPv6 connection. Global addresses are never listed, as public IPv4 ones are not:
  the credential travels over plain http, so a network with only global IPv6 addresses is heard and
  listed but announces no address. Tunnel, container, bridge-port, isolated-bridge and peer-to-peer
  interfaces contribute no IPv6 address, and an explicit tailnet IPv6 bind is a direct endpoint that
  discovery never announces, since a tunnel holds it. An explicit IPv4 bind is listed as asked, as
  it was before IPv6, while an explicit unique-local IPv6 bind needs an eligible interface to hold
  it. On Linux the kernel's flags (`/proc/net/if_inet6`) exclude temporary, deprecated and tentative
  addresses; elsewhere a held temporary address can be listed until the interface drops it. A
  presence is link-scoped and already carries the stable environment id and key, so a temporary
  address adds no stable identifier. Tailscale's IPv6 range tags an address as tailnet only on a
  tunnel interface, since any host on a link can advertise that range.
- **The service listener.** The listener is fixed for the life of the process. The service binds
  `::` only when a real, non-tunnel interface holds a stable unique-local address when it starts,
  and `0.0.0.0` otherwise, because a `::` listener completes TCP handshakes with any routable IPv6
  peer before the gate closes them. On Linux a unique-local address still in duplicate-address
  detection (not one that failed it, which keeps the tentative flag) is given a bounded time to
  settle first, and the decision and its reason are logged. A unique-local address that arrives
  after the choice needs a service restart. The connection string and the pairing address come from
  the bind host: an IPv6 address is named only when the listener is `::`, and it is a stable
  unique-local address of an eligible interface. The service's local origin stays
  `http://127.0.0.1`, which a `::` listener also takes; an explicit `::` bind uses `http://[::1]`.
  Commands that bind nothing, such as the CLI auth commands, make no listener choice. A link-local
  address names no network without a zone and a URL cannot carry one, so an explicit bind to one is
  named without its zone, and a wildcard bind (any spelling of the unspecified address) is never
  named by a link-local address.

## Trust

Discovered and trusted are separate states with a one-way door between them that only a person or
an already trusted machine opens.

- A discovered machine is listed (`peerLinks.discovered`, `t3 environment discovered`, and after the
  links in `t3 environment list`) with its fingerprint. It has no access here and this machine
  sends it nothing: no pairing code, no token, no request.
- **Trust waits for the encrypted channel.** Discovery announces plain-http IPv4 addresses on the
  local network, and a pairing code never goes over plain http there. So this slice delivers
  discovery, listing, the identity proof and the stored key; `peerLinks.trustDiscovered` and
  `t3 environment trust` refuse with `needs_encrypted_channel`, and the listings print no trust
  command. Trust opens with the Noise channel
  ([#65](https://github.com/Mearman/t3code/issues/65)). A discovered machine can be linked
  meanwhile with `t3 environment link` at an https address, as any machine can.
- **Linking at an approved identity.** A link may carry `expectedFingerprint`, which trust will
  use. Before any pairing code is sent, the answering server must sign a fresh nonce and its
  environment with the private half of the key of that fingerprint
  (`/.well-known/t3/mesh-identity-proof`). The key is then stored on the link
  (`PeerLink.meshIdentityKey`) in the fork's own table, so an upstream rebuild of the link table
  keeps it. A later link that proves a different key is refused with `identity_changed`, naming
  both fingerprints; unlinking and linking again is how the user accepts the new key.
- **What the proof does and does not stop.** It stops a server that copied the public key or the
  announcement and has no path to the real machine. It does not stop an active relay: the request
  names an origin, but the server cannot check it, so a relay forwards the request unchanged to the
  real machine's public proof route and passes the answer back, and that access is all it needs to
  redeem a stolen pairing code there. Nor does it stop an https name whose certificate the attacker
  holds. The encrypted channel must bind the proof to the channel itself.
- The other approval path is a client paired with both machines: it already mints a code on one
  for the other through `peerLinks.pairLink`, and the client surfaces will offer discovered
  machines there ([#68](https://github.com/Mearman/t3code/issues/68),
  [#69](https://github.com/Mearman/t3code/issues/69)).
- The way out is unlinking, as for any link: the machine drops back to discovered.

## Routes

Linking and client connections both travel inside a Noise NK channel to the identity stored on
the link (the channel, certificate and mux are in `packages/shared/src/mesh`). Under it a router
chooses the physical path: any announced address, any https origin, or a relay. Each candidate is
probed with the same handshake that will carry the traffic, scored by smoothed round trip, and the
best plus one warm standby kept; new streams move when a candidate is clearly better or the active
path misses keepalives, and the interface watch that drives announcements also drives re-probing.
Inside the channel the target serves its normal HTTP and WebSocket routes, so every scope and fence
applies unchanged ([#65](https://github.com/Mearman/t3code/issues/65),
[#66](https://github.com/Mearman/t3code/issues/66)).

## Relay

With no direct path, the initiator picks a source route through at most two trusted machines that
report reaching the target. Each hop checks the caller's session, that the target is pinned there,
the path rules and per-caller limits, and forwards nothing before its own handshake with the target
succeeds, so a relay cannot be pointed at arbitrary hosts. The inner channel is end to end, so a
relay sees only ciphertext and metadata. Machines behind NAT hold outbound channels to their best
peers so relayed traffic can reach them. Under `privateNetworkOnly` relayed connections are refused
unless the owner enables them ([#67](https://github.com/Mearman/t3code/issues/67)).

## Migration from tunnel links

Links made with a pairing code over an ssh tunnel to loopback keep working throughout. A fleet moves
by trusting each discovered machine at its fingerprint while the tunnel link stands, letting the
link gain the mesh route beside its loopback URL, checking a thread over it, then dropping the
tunnel URL and the tunnel. After that, provisioning only starts the server with linked environments
on and approves fingerprints ([#70](https://github.com/Mearman/t3code/issues/70)).
