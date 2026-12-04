// Keep hand-written request identifiers readable while meeting the wire minimum.
export const rpcId = (label) => label.padStart(32, '0')
