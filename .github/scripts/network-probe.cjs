// Records what this host's network stack does with the calls the mesh discovery transport relies on, so a platform's behaviour is read from a run rather than from libuv's source. It prints facts and fails only when the probe itself breaks, never on how the platform answers.
const dgram = require("node:dgram");
const os = require("node:os");

const GROUP = "ff02::5433";
const PORT = 54335;
const ZERO_MAC = "00:00:00:00:00:00";

const interfaces = os.networkInterfaces();

console.log(`platform=${process.platform} arch=${process.arch} node=${process.version}`);
console.log("\nos.networkInterfaces():");
for (const [name, entries = []] of Object.entries(interfaces)) {
  for (const entry of entries) {
    console.log(
      JSON.stringify({
        name,
        family: entry.family,
        address: entry.address,
        netmask: entry.netmask,
        mac: entry.mac,
        internal: entry.internal,
        scopeid: entry.scopeid ?? null,
      }),
    );
  }
}

const zeroMac = Object.entries(interfaces)
  .filter(([, entries = []]) => entries.some((entry) => entry.mac === ZERO_MAC))
  .map(([name]) => name);
console.log(`\ninterfaces reporting a zero MAC: ${JSON.stringify(zeroMac)}`);

const outcome = (promise) =>
  promise.then(
    (value) => ({ ok: true, value }),
    (error) => ({ ok: false, code: error.code ?? null, message: String(error.message) }),
  );

const bound = (socket) =>
  new Promise((resolve, reject) => {
    socket.once("error", reject);
    socket.bind({ port: PORT, address: "::", exclusive: false }, () => {
      socket.removeListener("error", reject);
      resolve();
    });
  });

const closed = (socket) => new Promise((resolve) => socket.close(resolve));

// Joins, sends to and leaves the group on one interface, naming the interface the way `scope` says.
async function probeScope(label, scope, group) {
  const socket = dgram.createSocket({ type: "udp6", reuseAddr: true });
  const steps = {};
  try {
    steps.bind = await outcome(bound(socket));
    if (!steps.bind.ok) return { label, scope, steps };
    steps.join = await outcome(Promise.resolve().then(() => socket.addMembership(group, scope)));
    steps.setInterface = await outcome(
      Promise.resolve().then(() => socket.setMulticastInterface(scope)),
    );
    const heard = new Promise((resolve) => {
      const timer = setTimeout(() => resolve(false), 1500);
      socket.once("message", () => {
        clearTimeout(timer);
        resolve(true);
      });
    });
    steps.send = await outcome(
      new Promise((resolve, reject) => {
        socket.send(Buffer.from("probe"), PORT, group, (error) =>
          error ? reject(error) : resolve(undefined),
        );
      }),
    );
    steps.heardOwnDatagram = { ok: true, value: await heard };
    steps.leave = await outcome(Promise.resolve().then(() => socket.dropMembership(group, scope)));
    steps.leaveAgain = await outcome(
      Promise.resolve().then(() => socket.dropMembership(group, scope)),
    );
  } finally {
    await closed(socket);
  }
  return { label, scope, steps };
}

async function main() {
  const targets = [];
  for (const [name, entries = []] of Object.entries(interfaces)) {
    for (const entry of entries) {
      if (entry.family !== "IPv6" || entry.internal || !entry.address.startsWith("fe80:")) continue;
      targets.push({ name, entry });
    }
  }
  console.log(`\nIPv6 link-local interfaces probed: ${targets.length}`);
  for (const { name, entry } of targets) {
    // The three spellings of one scope: the interface name, its index and the bare address.
    const spellings = [
      ["name", `${entry.address}%${name}`],
      ["index", `${entry.address}%${entry.scopeid}`],
      ["bare", entry.address],
    ];
    for (const [label, scope] of spellings) {
      const result = await probeScope(`${name}:${label}`, scope, GROUP);
      console.log(JSON.stringify(result));
    }
    const scopedGroup = await probeScope(
      `${name}:group-with-index`,
      entry.address,
      `${GROUP}%${entry.scopeid}`,
    );
    console.log(JSON.stringify(scopedGroup));
  }
}

main().catch((error) => {
  console.error(error);
  process.exitCode = 1;
});
