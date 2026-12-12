// Keep hand-written request identifiers readable while matching wire types.
const MASK64 = (1n << 64n) - 1n
export const rpcId = (label) => {
  let hash = 0xcbf29ce484222325n
  for (let i = 0; i < label.length; i++) {
    hash = ((hash ^ BigInt(label.charCodeAt(i))) * 0x100000001b3n) & MASK64
  }
  return hash === 0n ? 1n : hash
}
export const attemptId = (label) => label.padStart(32, '0')
