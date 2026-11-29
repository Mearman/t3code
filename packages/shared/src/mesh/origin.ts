// `.invalid` never resolves (RFC 6761), so nothing reaches a mesh origin except the channel.
const MESH_HOST = /^([a-z2-7]{32})\.t3-mesh\.invalid$/u;

/** The origin that names the environment holding the identity key of `fingerprint`. */
export function meshOriginFor(fingerprint: string): string {
  return `http://${fingerprint.replace(/[\s-]/gu, "").toLowerCase()}.t3-mesh.invalid`;
}

/** The fingerprint a mesh origin names, if `url` is exactly one. */
export function meshOriginFingerprint(url: string): string | undefined {
  const parsed = URL.parse(url);
  if (
    parsed === null ||
    parsed.protocol !== "http:" ||
    parsed.port !== "" ||
    parsed.username !== "" ||
    parsed.password !== "" ||
    (parsed.pathname !== "/" && parsed.pathname !== "") ||
    parsed.search !== "" ||
    parsed.hash !== ""
  ) {
    return undefined;
  }
  return meshHostFingerprint(parsed.hostname);
}

/** Whether `hostname` lies under the mesh's own domain, well-formed fingerprint or not. */
export function isMeshDomainHost(hostname: string): boolean {
  const host = hostname.toLowerCase().replace(/\.+$/u, "");
  return host === "t3-mesh.invalid" || host.endsWith(".t3-mesh.invalid");
}

/** The fingerprint a host name names, if it is a mesh host. */
export function meshHostFingerprint(hostname: string): string | undefined {
  return MESH_HOST.exec(hostname)?.[1];
}
