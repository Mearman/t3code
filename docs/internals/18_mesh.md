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
(presence, identity proof, static key certificate) has its own signing context, so a signature
for one never verifies as another.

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
- **What the host must allow.** macOS gives a process the multicast sends and receives only with
  local network access: otherwise each send fails with `EHOSTUNREACH`, which discovery warns about,
  and nothing sent to the group arrives. Command-line tools run from Terminal or over SSH have it,
  launchd agents do not get it automatically
  ([TN3179](https://developer.apple.com/documentation/technotes/tn3179-understanding-local-network-privacy)),
  and a tmux session that outlives the SSH session that started it has been seen without it. A
  firewall that denies inbound traffic drops announcements until UDP on the discovery port is
  allowed, and can drop a machine's own looped-back multicast, which nothing reports. A real-socket
  test therefore asserts joins and unicast delivery, never delivery to the group.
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
- **Trust goes through the encrypted channel.** Discovery announces plain-http IPv4 addresses on the
  local network, and a pairing code never goes over plain http there. `peerLinks.trustDiscovered`
  and `t3 environment trust` first open the channel (below) to the identity of the approved
  fingerprint at the announced addresses, then link at the mesh origin that names that identity, so
  the pairing code, the token and all later link traffic travel only inside it. A machine without
  the channel (an older or upstream server) is refused with `needs_encrypted_channel` and is sent
  nothing but the upgrade request. The listings name the trust command but never build one from
  network-supplied text.
- **Linking at an approved identity.** A link may carry `expectedFingerprint`, which trust will
  use. Before any pairing code is sent, the answering server must sign a fresh nonce and its
  environment with the private half of the key of that fingerprint
  (`/.well-known/t3/mesh-identity-proof`). The key is then stored on the link
  (`PeerLink.meshIdentityKey`) in the fork's own table, so an upstream rebuild of the link table
  keeps it. A later link that proves a different key is refused with `identity_changed`, naming
  both fingerprints; unlinking and linking again is how the user accepts the new key.
- **What the proof does and does not stop.** Over https it stops a server that copied the
  public key or the announcement, but not an active relay: the server cannot check the origin a
  request names, so a relay forwards it to the real machine's public proof route and passes the
  answer back. Inside the channel the proof is still asked for, but the channel itself is the
  binding: it ends at a static key the pinned identity certified, which a relay does not hold.
- The other approval path is a client paired with both machines: it already mints a code on one
  for the other through `peerLinks.pairLink`, and the client surfaces will offer discovered
  machines there ([#68](https://github.com/Mearman/t3code/issues/68),
  [#69](https://github.com/Mearman/t3code/issues/69)).
- **Pinning without approval.** Moving a tunnel link onto the mesh (below) is the one path that
  stores a key no person approved: with no `--fingerprint`, it pins the key the tunnel proves when
  it runs. A dry run lists each fingerprint, but that comparison binds nothing: a key that changes
  between the dry run and the move is pinned unseen. Only `--fingerprint` for one machine moves a
  link to the identity a person compared. `--all` takes no fingerprint, since one list of approvals
  per machine is what moving one at a time already is.
- The way out is unlinking, as for any link: the machine drops back to discovered.

## Routes

Linking and link traffic travel inside the channel to the identity stored on the link. Inside it the
target serves its normal HTTP routes, so every scope and fence applies unchanged. A link through the
channel keeps the addresses that last reached its machine, refreshed whenever discovery hears it, so
it works with discovery off, with the machine unheard and after a restart, and unlinking still ends
its session there.

### Choosing a route

[`routes.ts`](../../packages/shared/src/mesh/routes.ts) ranks the ways known to reach one identity,
with no I/O of its own; [`MeshChannels.ts`](../../apps/server/src/mesh/MeshChannels.ts) dials them.

- **Candidates.** The addresses the machine announces, the addresses its link keeps, the addresses
  that last completed a handshake here, and the address of the open channel, however it was learnt.
  An https origin, a loopback tunnel and a tailnet address are each only an address.
- **Measured by reaching the identity.** A route is measured by opening the channel over it,
  certificate check and Noise handshake included, then closing it. A ping or an open port says
  nothing about whether the pinned identity answers there; a completed handshake says exactly that.
  The open channel is always checked too, by one small request inside it, which takes no handshake
  and no slot at the machine and which a route gone dark under an open connection fails: only that
  shows the channel itself works, where a handshake shows only that the address takes new ones. The
  check says nothing about price, since its time includes the machine answering, and counts as
  failed only when it goes unanswered: a stream the channel refuses, full here or draining there,
  says nothing about the route. A handshake over the open channel's route that fails counts against
  the route only when nothing shows that channel alive: its check this round unanswered or refused,
  and no keepalives on it. Otherwise it is only new connections that fail, as when the machine's
  handshake slots are taken, and the working channel stays. Prices come from handshakes alone. A
  route's price is the median of its last three, and it is compared with another only once three
  back it, so neither a lone slow first sample nor one outlier later moves the active route; a route
  already priced takes two agreeing samples to change, a new one three. The open channel's route is
  priced first from the budget, ahead of the others, while it is short of those three, after a
  network change and again every few intervals, so a path that degrades under a long-lived channel
  is left. That pricing is asked for at most once a measuring interval, a network change included,
  and its handshake goes after the other routes' in the round, so neither an address that refuses
  new connections, answers them busy or leaves them unanswered while its channel works, nor an
  interface that changes at every poll, lets it take the whole budget or hold the other routes'
  measurements behind its dial deadline. Each kind of route can add a standing cost, which
  is how a relay route
  ([#67](https://github.com/Mearman/t3code/issues/67)) joins as another kind.
- **Busy answers.** A machine that answers that it is full was reached, but anything that holds the
  address can answer that, so only a few busy answers in a row count as reaching it; after that each
  counts as a failure. A busy answer shows only that the address answers, so it leaves failures
  another check counted standing.
- **No flapping.** A working route replaces the active one only when it is clearly cheaper, by a
  ratio and by an absolute margin, and not soon after the last switch. A channel replaced by a
  cheaper route carries its requests to the end before it closes.
- **A dead route.** Consecutive failed measurements mark a route down. The best other working route
  takes new requests at once, and a channel over the down route is closed, so requests stuck on it
  fail rather than hang. A channel whose keepalives go unanswered marks its route down the same way,
  at once. A down route is measured or dialled again only after a longer wait, except that when
  every route is down a request may still try one: at once a route whose channel was found dead
  since a request last dialled it, since that was no failed dial, and otherwise the one tried least
  recently, at most one such dial a measuring interval for the machine, so a machine whose route
  comes back is reached without waiting out the longer wait.
- **Channels end.** The machine closes an idle channel, and at an anonymous channel's lifetime it
  drains it: no new streams, a grace for open ones, then close. A drain is not a failed route: the
  draining channel stops taking requests, the ones on it finish, and the next request opens a new
  channel at the best route. Measuring never opens a channel to keep. Only a request's dial presents
  a resumption ticket, and only at the address that earned it; a measurement never spends one, so
  measuring cannot move a channel between the machine's pools.
- **Network changes.** When discovery sees the interfaces change, each in-use machine is measured
  again at once (the open channel checked inside it, its route priced once its pricing wait from the
  last interval has passed), the switch delay is lifted until the next deliberate switch (a failover
  meanwhile leaves it lifted), and one failed measurement marks a route down. With discovery off, a
  dead route is found by the periodic measurement, later.
- **Cost.** A machine is measured only for a while after a request last used it. Measuring an open
  channel is traffic that keeps it from the machine's idle close, so a channel nobody uses stays
  open for at most that while plus the idle limit, then closes. Handshakes run one at a time, so
  measuring holds at most one of the machine's per-source slots, and come from a small budget that
  refills slowly, spent on the least recently measured route first so every route takes its turn;
  the open route's pricing, served ahead of them, takes less of it each interval than it earns.
  Requests that find no open channel dial from a budget of their own: one dial per known route at
  once, then one more each refill. Routing state is kept for a bounded number of machines; the least
  recently used one with no open channel makes room, and unlinking a machine drops its state.
- **Clock.** Routes are scheduled on a monotonic clock, so a wall clock step neither stalls
  measuring nor blocks a switch.
- **Known limits.** A request already riding a route that went dark fails once the channel's
  keepalives go unanswered. With a responder that offers no keepalive it waits for two failed
  measurements: the channel's check timing out, or, while the channel is full and the check has no
  stream, a handshake to its address failing ([#84](https://github.com/Mearman/t3code/issues/84)).
  A full channel to such a responder whose address stops taking new connections, though the channel
  works, is then closed too. After a network change that handshake is the open route's pricing, which
  waits out the measuring interval since it was last asked for, so a route that went dark under such
  a channel can be marked down up to one interval later than a route with a free stream or
  keepalives. Addresses that completed a handshake are kept in memory only. Only the
  server routes so far; browsers and the mobile app cannot open the channel
  ([#79](https://github.com/Mearman/t3code/issues/79)).

### The channel

[`packages/shared/src/mesh`](../../packages/shared/src/mesh) holds the construction;
[`apps/server/src/mesh`](../../apps/server/src/mesh) serves it.

- **Construction.** `Noise_NK_25519_ChaChaPoly_SHA256` ([Noise, revision
  34](https://noiseprotocol.org/noise.html)) on the audited `@noble` primitives, checked against
  published NK test vectors. NK fits: the initiator knows the responder's key in advance and the
  responder learns nothing about who connects; who the initiator is gets settled by the pairing code
  and the bearer token inside, as on any other transport. Each server holds a static X25519 key in
  memory only, new at every start, and its identity key certifies that key for its environment.
- **Invariants.** The channel is an upgrade on the server's own listener, so it is reached wherever
  the server is. The initiator uses only a static key that the identity pinned for the environment
  it means to reach certified, and sends nothing before the handshake but the upgrade and its first
  handshake message, which the responder checks for shape before any key agreement. Inside, each
  stream is one HTTP connection handed to the server's own listener as coming from the outer
  connection's client; forwarding headers inside are never trusted, since the initiator wrote them,
  and no inner request counts as from this host.
- **Mesh origins.** A link through the channel is stored at `http://<fingerprint>.t3-mesh.invalid`.
  `.invalid` never resolves (RFC 6761), so the HTTP clients' `fetch` sends such a request through
  the channel to that identity or fails; there is no path to it in clear. `peerOrigin` accepts a
  mesh origin, and a link at one needs the same fingerprint approved, so a proof answered by a relay
  cannot pin another key. OAuth binds the token to that origin's `/mcp`.
- **No mesh host in clear.** A request that names a `*.t3-mesh.invalid` host without arriving on a mesh stream is refused before authentication. The server builds a DPoP proof's expected URL from `Host`, so a proof signed for a mesh origin is valid only inside a channel.
- **What it protects.** The pairing code, token and traffic are confidential and authenticated
  against a passive tap or an active relay; a relay, or a server with a copied key, certificate or
  announcement, cannot finish the handshake. Each channel has fresh ephemeral keys on both sides, so
  a recorded session replayed to the responder fails at its first transport message. A changed
  identity key is refused with `identity_changed` before any code is sent.
- **Over a WebSocket.** Browsers and React Native can send only the standard WebSocket handshake, so the route also accepts one with the subprotocol `t3-mesh`. The bytes of its binary messages, concatenated, are the records the custom upgrade carries, and both upgrades feed one record pipe, so every bound below holds on both. A message is at most one whole record, `permessage-deflate` is never agreed (ciphertext does not compress), and any other subprotocol set is refused. The responder closes a text message with 1003, a message over the bound with 1009, a framing violation with 1002 and a channel violation with 1008. Features are agreed inside the encrypted handshake on both transports, never in the subprotocol.
- **Origin.** A handshake carrying an `Origin` is admitted as it is when that origin is a browser origin the cookie policy trusts or the hosted app for this build's channel. Any other `Origin` is admitted only when three tests hold, in order: its host is one this machine knows for itself (a loopback host, one of its addresses, its host name, `<first label>.local`, its T3 Connect host name or its tailnet name); its host and port equal, in canonical form, the host the browser dialled (`Host`, or `X-Forwarded-Host` from a loopback proxy); and the connection arrived where that host points (an address on that local address, a loopback host from a loopback peer, a name on one of this machine's addresses). The port compared is the one the browser dialled, as `Host` records it, never the one the connection arrived on, since a port mapping or reverse proxy may change it. `Host` is never trusted alone: it is compared only after the first test, which a rebinding page (an attacker's name re-pointed here) fails. The other two stop pages this machine never served: a page at `localhost` on another machine, a device elsewhere holding this machine's LAN address, and another service on this machine at another port. A development page through the Vite proxy arrives from loopback, so it is admitted by host name or `localhost` and refused by LAN address, since an address `Origin` must arrive on that address. `Origin: null` and an empty host are refused. Every refusal is decided before admission, so a refused page takes no slot, spends no ticket and costs no key agreement, and a page sharing the user's source address cannot hold the anonymous slots the user's own client needs. The configured names are read in the background and the last ones served, so an admission never waits on a read. The rule binds browsers only: anything else can send any `Origin`, and a handshake without one is a network peer. A peer that answers name queries for this machine's name on the LAN passes the rule and has what any network peer has ([#119](https://github.com/Mearman/t3code/issues/119)). A page, which cannot set headers, carries its early first message as a second subprotocol, `t3-mesh-ticket.<field>`; only `t3-mesh` is selected, so it is never echoed.
- **Two pools.** A channel is anonymous until a request inside it presents a credential this machine
  issued (a link's bearer, an MCP client's or a client session); then it moves to an authenticated
  pool that anonymous channels cannot fill. The anonymous pool is small, with a short idle limit and
  a short lifetime; the authenticated pool has an idle limit and no lifetime. A stream must show
  traffic within its pool's idle limit, which every long-lived one here does (the linked thread
  relay sends a heartbeat, and forwarded waits are bounded well inside it). Each pool caps channels
  in total and per source (an IPv6 /64 counting as one).
- **Tickets.** Only a channel on which a credential has shown, and whose initiator said inside the channel that it can resume, is handed a ticket, once: it admits the initiator's next channel to the authenticated pool, so a linked machine reconnects past a full anonymous pool. The notice carries the responder's current certificate with the ticket, and the initiator keeps the two together, with the route that earned them, only when they verify as the pinned identity's for that channel's key. To resume, the initiator builds the first handshake message itself, before the upgrade, encrypted to that certified key with the ticket inside, and sends it in the upgrade's `t3-mesh-ticket` field (a header, or a `t3-mesh-ticket.<field>` subprotocol from a page). So admission is decided at the upgrade, as for any channel: a good ticket buys a free authenticated slot and is spent in that same step, the responder answers with its handshake reply in place of the certificate, and the initiator tells the two apart by size. No attempt holds a ticket while it stalls, and nothing that arrives after the upgrade can take back a slot it bought, except a credentialed channel that the authenticated pool refuses (one of its own source's if that source is at its cap, otherwise any source's). Reading the field costs one X25519 agreement, one ChaCha20-Poly1305 open of the ticket and a 32-byte random draw for an ephemeral key, which is derived, and the reply written, only for a good ticket that found a slot; so a false or spent field costs those three, then an ordinary first contact if the anonymous pool has room, or a 503; a good one, a replay of an unspent field included, costs the whole handshake, three X25519 operations, and an authenticated slot. Each read spends a token from its own source's ticket rate first, given back for any good ticket, so only a source sending false fields runs out. That rate is never shared between sources: when its table is full, the source used least recently is forgotten and a newcomer starts with a full burst, so a linked machine's good ticket meets no state any other source can spend, however many /64s other senders hold, and is admitted whenever the authenticated pool has a slot. The cost of that: a source the table still holds has its fields left unread once its own tokens are spent, its upgrade going on as a first contact or a 503, but a sender cycling more sources than the table holds is forgotten before each returns, so a sender with many sources can make the responder run one X25519 agreement per upgrade it sends, bounded only by how fast it can open connections. Anything else in the field, an earlier build's clear ticket included, is ignored and the upgrade is admitted as a first contact, so an earlier initiator still connects; it never announces, so it is never sent a ticket it would put in the clear. A good ticket is spent when the responder has read it and answers its upgrade with anything but 503: a resumption, or a first contact when the authenticated pool has no free slot. A field the responder did not read and spend leaves its ticket good until it expires: one answered 503, one refused before the read (the Origin rule's 403, a malformed upgrade, linking off), one whose source's ticket rate was spent, one this side failed to read (the provider or the random draw faulting, which also gives the token back), and one whose connection was lost after the upgrade went out. The initiator keeps its ticket when the upgrade never went out (no connection) or was answered 503, and drops it after anything else, so in the other cases it has given up a ticket the responder still honours. A recorder of such a message can replay it while the ticket lives and gains a channel it cannot use, since it lacks the initiator's ephemeral key, which holds an authenticated slot until the anonymous lifetime and grace end, unless a credentialed channel the authenticated pool refuses takes the slot first. Unspent fields accumulate: each is good until its ticket expires (the ticket lifetime, a day by default), a newer ticket for the same link not voiding an older one, so whoever can withhold or corrupt a linked machine's early field on its path (a TLS-terminating proxy on a `wss:` route, anyone on a `ws:` path) keeps one good field per reconnect of that machine, and can spend them together, each holding an authenticated slot until the anonymous lifetime and grace end, so as to fill the authenticated pool. What bounds it: one field per reconnect on a path the sender holds, each spent once, each slot held for one anonymous lifetime and grace, and any credentialed channel the authenticated pool refuses taking such a slot back, so channels already authenticated stay, and a linked machine that reaches a channel and shows a credential takes a slot back; one resuming on its ticket alone meets the full pool, is answered 503 and keeps its ticket, and with the anonymous pool also kept full ([#82](https://github.com/Mearman/t3code/issues/82)) it is held out for as long as the stock lasts. A sender without that path collects none. A channel on a ticket alone earns no ticket, and is drained and closed at the anonymous lifetime and grace unless a credential shows; until then the authenticated idle limit applies, and there is no handshake deadline, the handshake having finished at the upgrade. A ticket is not tied to the address that presents it, as a linked machine reconnects from wherever it now is, but the initiator presents it only on the route that earned it. Tickets live in memory, so after a restart a linked machine's first channel is anonymous until its first request. Anonymous admissions from one source are also rate limited, so a source that opens and drops channels in a loop runs a bounded number of key agreements per refill; clients behind one NAT share that rate. A source is forgotten only once its rate has refilled, which gives it nothing; when the table is full of sources still refilling, every source it does not track shares one rate, so cycling through more sources than the table holds raises the total by one source's rate and no more. The price is paid by sources the table does not yet track: while a sender keeps it full of sources still refilling, a new machine's first channel and a returning forgotten one share that rate with the sender, alongside the slot holding [#82](https://github.com/Mearman/t3code/issues/82) records. The rate is measured on a monotonic clock, so a wall-clock step (an NTP correction, a resumed machine) never reaches it; a source never gains from a step and is never held past one refill.
- **Lifetime with drain.** At the anonymous lifetime, a channel that is anonymous or on a ticket
  alone takes no new streams and tells the initiator, which opens a fresh channel for new requests
  and closes the drained one once its last stream ends. A stream opened after the drain began is
  refused before anything on it is read, however many there are: these refusals do not count toward
  the bound on refused streams, as the initiator may have sent them before it heard. The initiator
  never opens more streams than the cap both sides share, a protocol constant, waiting for one to
  end instead (a request that waits gives up when its caller aborts it, and moves to a fresh
  channel if its channel drains or closes meanwhile), so a refusal is always such a crossing, and it
  sends the request once more on the fresh channel. A
  stream reset any other way is never sent again, as the responder may have acted on it. The streams
  already open get a bounded grace. Turning linking off closes every channel, handshaking ones
  included, and a channel closes when its initiator is slow to finish the handshake, when nothing
  has passed either way for its pool's idle limit, or when its initiator stops reading the replies.
- **Features.** The responder lists what it offers as bits in its handshake reply's payload,
  which is encrypted and part of the handshake hash, so nothing in between can read or strip it;
  a reply without the list is refused, and unknown bits are ignored. A
  feature the responder did not offer is never used: the initiator refuses to send it and the
  responder refuses to receive it. Each new frame type or behaviour gets a bit, so builds of
  different ages keep a channel up. `ws` streams are one: a responder that offers them hands each, one connection that upgrades to a WebSocket such as the RPC socket at `/ws`, to its listener as it does an `http` stream. [`streamKinds.ts`](../../packages/shared/src/mesh/streamKinds.ts) is the one definition of the kinds a listener takes.
- **Keepalives** (a feature). A route that goes dark without closing the connection would hold a
  request until something noticed. Once per interval the initiator checks each channel it holds:
  anything the responder sent since the last check shows the route is alive, however slowly it
  arrives, so a busy route is never probed. A quiet one is sent a PING on the reserved stream 0
  carrying an 8-byte counter, and only a PONG echoing the latest counter answers it. After a fixed
  number unanswered in a row the initiator publishes the route on `MeshChannels.routeFailures` and
  closes the channel, so the next request opens another; the route chooser
  ([#66](https://github.com/Mearman/t3code/issues/66)) is that stream's reader. Only an initiator
  pings: a PING reaching an initiator closes the channel. The responder never counts a keepalive as
  activity, so keepalives cannot keep a channel open past its idle limit; an anonymous channel's
  idle limit is shorter than a dark route takes to be reported, so in practice keepalives watch
  authenticated channels. A relay ([#67](https://github.com/Mearman/t3code/issues/67)) sees only
  ciphertext and cannot tell a PING from traffic, so that guarantee holds at the end responder, not
  at a relay's own limits; and a path that delays or drops records can make a route look failed,
  which can steer the choice among a machine's routes but opens nothing.
- **What it does not.** It does not hide that two machines talk, when, or how much. A sender with
  many source addresses can fill the anonymous pool and keep it full by reopening channels as they
  close, which delays a new, unlinked machine's first contact (trust) and a linked machine's first
  channel after a restart, until its first request is in; channels already authenticated are
  unaffected, and a linked machine holding its ticket gets past it whenever the authenticated pool
  has a slot, however many sources the sender holds, unless its own source has spent its ticket
  rate on false tickets, as a source shared with a sender presenting them behind one NAT does
  ([#82](https://github.com/Mearman/t3code/issues/82)). The early first message travels before
  any certificate from that address is seen: a host that has taken over the route that earned it
  cannot read it, but can replay it to the real machine, spending the ticket for a channel the
  replay cannot use, so the real machine's next channel starts anonymous; so can whoever records it
  on the path and drops the original, or replays any copy the responder did not read and spend
  (see Tickets), holding an authenticated slot it cannot use until the anonymous lifetime and grace
  end. Such fields accumulate while their tickets live, so a sender holding a linked machine's
  path can stock them and spend them together to fill the authenticated pool: a ticket-only
  resumption is then answered 503 and keeps its ticket, and with the anonymous pool also kept full
  it is held out while the stock lasts, though a channel that shows a credential takes a slot back
  (see Tickets). A leaked static key also opens the tickets in early messages recorded while it was
  certified. A
  leaked static key and its certificate stay usable until the certificate expires, which can be up
  to a day after the leak, even across a restart: the running server certifies the same key afresh
  twice a day, and the verifier checks only expiry. Only HTTP streams are carried
  ([#78](https://github.com/Mearman/t3code/issues/78)), and only servers open channels
  ([#79](https://github.com/Mearman/t3code/issues/79)).

## Relay

With no direct path, the initiator picks a source route through at most two trusted machines that
report reaching the target. Each hop checks the caller's session, that the target is pinned there,
the path rules and per-caller limits, and forwards nothing before its own handshake with the target
succeeds, so a relay cannot be pointed at arbitrary hosts. The inner channel is end to end, so a
relay sees only ciphertext and metadata. Machines behind NAT hold outbound channels to their best
peers so relayed traffic can reach them. Under `privateNetworkOnly` relayed connections are refused
unless the owner enables them ([#67](https://github.com/Mearman/t3code/issues/67)).

## Migration from tunnel links

Links made with a pairing code over an ssh tunnel to loopback keep working throughout.
`t3 environment migrate` (and `peerLinks.migrateToMesh`, which takes what linking takes) moves
one link or all of them, and is safe to run again. Only links with a loopback address are moved;
an https, tailnet or LAN link is left as it is, since moving it would change a working route for
no gain and could only be undone with a new pairing code.

- **Same credentials.** A link session's token is not bound to the origin it was issued at, so
  the link keeps its token, access and dates and only its addresses change. No pairing code is
  needed, and none is sent.
- **Which identity.** The link's stored key, or else the key whatever answers at the link's loopback
  tunnel addresses proves now, which must match `--fingerprint` when one is given. Its other
  addresses are never asked, since anyone on their network could answer there. Without a fingerprint
  that is pinning on first use: it binds the key to whoever holds the tunnel's port at the time, not
  to the machine the link was made with. A local process holding the port while the tunnel is down,
  announcing the link's environment id, would be pinned, and re-linking the real machine then needs
  an unlink first. That process can already take the link's token in clear today, since a tunnel
  link is plain http checked only by environment id, so pinning makes the same exposure lasting
  rather than new. The machine must be heard with that key, by an announcement within discovery's
  time-to-live; heard with another, nothing is sent.
- **Verified first.** With the tunnel link untouched, the channel opens to that identity (it ends
  only at that key), the machine answers as itself there, and a thread read with the link's own
  token succeeds within a bound. A channel that drains at its lifetime is replaced by the channels
  themselves; a connection cut under the read is tried once more. Only then does one transaction
  replace the loopback addresses with the mesh origin and store the key and the heard addresses,
  refused if the link changed, was linked again or keeps another key. Each stored link gets its own
  outcome and `--all` carries on: an expired link is reported as expired and one whose token is gone
  as having lost its credential, both needing a new pairing code, and a row, address or key that
  cannot be read as unreadable; any unexpected failure of one link is that link's `failed` result. A
  dry run stops before the channel.
- **Going back.** There is no reverse command: unlink, then link again over the tunnel with a new
  pairing code. Linking at the old loopback address while the mesh link stands is refused as
  already linked at another address. A moved link holds only the mesh origin, so a server
  downgraded to one without the channel cannot reach it until it is unlinked and linked again.
- **Outside T3.** The ssh tunnel itself is left running for whatever started it to stop.
- **No agent tool.** Agents link only by asking the user in a card (`t3_environment_link`), never
  directly, and a move that pins an unapproved key or changes a fleet's links at once is the same
  kind of decision, so migration is a CLI and RPC action for the person running the fleet, with no
  MCP tool.
- **Known limit.** Migration and trust need the machine to be heard, and discovery does not cross
  routed networks, so machines that share only a tailnet keep their links, and `peerOrigin` keeps
  accepting plain http to a tailnet address until they can link through the channel without being
  heard ([#89](https://github.com/Mearman/t3code/issues/89)).
