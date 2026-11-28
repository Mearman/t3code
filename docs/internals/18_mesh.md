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
what people compare. Every signed statement (presence, static key certificate, initiator hello) has
its own signing context, so a signature for one never verifies as another.

## Discovery

- **LAN multicast, no external service.** Each server sends a signed presence statement to an IPv4
  Local Scope group (RFC 2365) on its own UDP port, with TTL 1, on every real interface, at a fixed
  interval and at once when its interfaces change. On start it first sends a query, which others
  answer (rate limited) so it fills its list without waiting an interval.
- **Why not mDNS.** DNS-SD on 5353 shares a port with the system responder (mDNSResponder, avahi),
  whose coexistence with a userland responder is unproven, and not every host runs avahi. A group
  and port of our own need no dependency and no daemon. Browsers cannot listen at all; they learn
  machines from their server's `peerLinks.discovered`.
- **A statement proves key possession, nothing more.** It carries the environment id, label, the
  addresses it serves at (what `DirectEndpoints` advertises) and a lifetime of minutes, signed by
  the identity key it names. Tampered, expired or foreign-protocol datagrams are dropped. A copied
  statement cannot carry another key, so two machines claiming one id show two fingerprints.
- **Where it runs.** Only where linked environments are on and managed policy lets remote clients
  in; otherwise the server neither announces nor listens. A port it cannot bind leaves discovery off
  and logged, never the server down. What it hears is kept for three intervals and saved in the
  state directory, so `t3 environment` lists it without a running server.

## Trust

Discovered and trusted are separate states with a one-way door between them that only a person or
an already trusted machine opens.

- A discovered machine is listed (`peerLinks.discovered`, `t3 environment discovered`, and after the
  links in `t3 environment list`) with its fingerprint. It has no access here and this machine
  sends it nothing: no pairing code, no token, no request.
- Trusting reuses peer linking unchanged. `peerLinks.trustDiscovered` (and
  `t3 environment trust <id> --fingerprint ... --pairing-code ...`) links through the addresses the
  machine announced with a pairing code from it, which is the owner's approval. The link carries
  `expectedFingerprint`: an address whose descriptor names another identity, or none, is skipped
  before the code is sent, so what the owner compared is what gets linked. Over plain HTTP this
  binds only as far as the route can be trusted, which is why plain-HTTP LAN addresses stay
  refused until the encrypted channel below carries them.
- The other approval path is a client paired with both machines: it already mints a code on one
  for the other through `peerLinks.pairLink`, and the client surfaces will offer discovered
  machines there ([#68](https://github.com/Mearman/t3code/issues/68),
  [#69](https://github.com/Mearman/t3code/issues/69)).
- The way out is unlinking, as for any link: the machine drops back to discovered.

## Routes

Linking and client connections both travel inside a Noise NK channel to the target's pinned
identity (the channel, certificate and mux are in `packages/shared/src/mesh`). Under it a router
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
