import { base64, buffer, concat, unbase64, utf8 } from '../../../bytes.js'
import { RotationStorageError, ServerKeyError } from '../../../errors.js'

const SIZE = 196, BATCH = 32 * SIZE, LIMIT = 4096
const DOMAIN = utf8('seagull-rpc/signing-key-rotation/v1\0')
type Head = { key: Uint8Array; version: number }
const same = (a: Uint8Array, b: Uint8Array) => base64(a) === base64(b)

async function advance(head: Head, raw: Uint8Array): Promise<Head> {
  if (raw.length !== SIZE) throw new ServerKeyError()
  const version = new DataView(raw.buffer, raw.byteOffset, raw.byteLength).getUint32(0)
  const old = raw.slice(4, 36), next = raw.slice(36, 68)
  if (!version || version > LIMIT || (head.version !== 0 && version !== head.version + 1) || !same(old, head.key) || same(old, next)) throw new ServerKeyError()
  const payload = concat(DOMAIN, raw.slice(0, 68))
  try {
    for (const [key, sig] of [[old, raw.slice(68, 132)], [next, raw.slice(132, 196)]] as const) {
      const imported = await crypto.subtle.importKey('raw', buffer(key), 'Ed25519', false, ['verify'])
      if (!await crypto.subtle.verify('Ed25519', imported, buffer(sig), buffer(payload))) throw new ServerKeyError()
    }
  } catch { throw new ServerKeyError() }
  return { key: next, version }
}

const DB = 'seagull-rpc-key-rotation-v1', STORE = 'records'
async function database(): Promise<IDBDatabase | undefined> {
  if (typeof indexedDB === 'undefined' || typeof indexedDB.open !== 'function') return undefined
  try {
    return await new Promise((resolve, reject) => {
      const req = indexedDB.open(DB, 1)
      let blocked = false
      req.onupgradeneeded = () => req.result.createObjectStore(STORE)
      req.onerror = () => reject(req.error)
      req.onblocked = () => { blocked = true; reject(new Error('IndexedDB blocked')) }
      req.onsuccess = () => { if (blocked) req.result.close(); else resolve(req.result) }
    })
  } catch (error) { throw new RotationStorageError(error) }
}
// A bounded, consistent snapshot: no WebCrypto await inside the transaction.
async function loadChain(key: Uint8Array): Promise<Uint8Array[]> {
  const db = await database(); if (!db) return []
  try {
    return await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE, 'readonly'), store = tx.objectStore(STORE)
      const records: Uint8Array[] = [], seen = new Set<string>()
      let invalid = false
      const read = (current: Uint8Array) => {
        const name = base64(current)
        if (seen.has(name)) { invalid = true; tx.abort(); return }
        seen.add(name)
        const req = store.get(name)
        req.onsuccess = () => {
          const value: unknown = req.result
          if (value === undefined) return
          if (!(value instanceof Uint8Array) || value.length !== SIZE || records.length >= LIMIT) { invalid = true; tx.abort(); return }
          records.push(value)
          read(value.slice(36, 68))
        }
      }
      read(key)
      tx.oncomplete = () => resolve(records)
      tx.onabort = () => reject(invalid ? new ServerKeyError() : new RotationStorageError(tx.error))
      tx.onerror = () => { /* onabort reports the error */ }
    })
  } catch (error) {
    if (error instanceof ServerKeyError) throw error
    throw new RotationStorageError(error)
  } finally { db.close() }
}
async function save(records: Uint8Array[], end: Uint8Array): Promise<void> {
  const db = await database(); if (!db) return
  try {
    await new Promise<void>((resolve, reject) => {
      const tx = db.transaction(STORE, 'readwrite'), store = tx.objectStore(STORE)
      let conflict = false
      // Checking the final key detects a newer transition committed by another tab.
      const entries = [...records.map(r => ({ key: base64(r.slice(4, 36)), value: r })), { key: base64(end), value: undefined }]
      for (const entry of entries) {
        const req = store.get(entry.key)
        req.onsuccess = () => {
          const existing: unknown = req.result
          if (existing !== undefined && (!(existing instanceof Uint8Array) || !entry.value || !same(existing, entry.value))) { conflict = true; tx.abort(); return }
          if (entry.value && existing === undefined) store.put(entry.value, entry.key)
        }
      }
      tx.oncomplete = () => resolve()
      tx.onabort = () => reject(conflict ? new ServerKeyError() : new RotationStorageError(tx.error))
      tx.onerror = () => { /* onabort reports the error */ }
    })
  } catch (error) {
    if (error instanceof ServerKeyError) throw error
    throw new RotationStorageError(error)
  } finally { db.close() }
}

export class RotationTrust {
  private current: Head
  private queue: Promise<unknown> = Promise.resolve()
  private seen: Set<string>
  constructor(key: Uint8Array) { this.current = { key: key.slice(), version: 0 }; this.seen = new Set([base64(key)]) }
  private locked<T>(fn: () => Promise<T>): Promise<T> {
    const result = this.queue.then(fn); this.queue = result.catch(() => {}); return result
  }
  private async refresh(): Promise<void> {
    const records = await loadChain(this.current.key)
    let head = this.current
    const seen = new Set(this.seen)
    for (const raw of records) {
      head = await advance(head, raw)
      const name = base64(head.key)
      if (seen.has(name)) throw new ServerKeyError()
      seen.add(name)
    }
    this.current = head
    this.seen = seen
  }
  async begin(): Promise<RotationCandidate> {
    return this.locked(async () => {
      await this.refresh()
      return new RotationCandidate(this, { key: this.current.key.slice(), version: this.current.version }, this.seen)
    })
  }
  async commit(candidate: RotationCandidate): Promise<void> {
    return this.locked(async () => {
      candidate.assertValid()
      await this.refresh()
      if (same(this.current.key, candidate.end.key)) { await save([], candidate.end.key); return }
      if (!same(this.current.key, candidate.start.key)) throw new ServerKeyError()
      await save(candidate.records, candidate.end.key)
      this.current = candidate.end
      for (const raw of candidate.records) this.seen.add(base64(raw.slice(36, 68)))
      await this.refresh()
      if (!same(this.current.key, candidate.end.key)) throw new ServerKeyError()
    })
  }
}
export class RotationCandidate {
  readonly records: Uint8Array[] = []
  end: Head
  private seen: Set<string>
  #invalid = false
  constructor(private trust: RotationTrust, readonly start: Head, seen: Set<string>) { this.end = start; this.seen = new Set(seen) }
  get known(): string { return base64(this.start.key) }
  async extend(encoded: unknown, fullBatch = false): Promise<void> {
    try {
      this.assertValid()
      if (typeof encoded !== 'string' || encoded.length > Math.ceil(BATCH / 3) * 4) throw new ServerKeyError()
      const proof = unbase64(encoded)
      if (!proof.length || proof.length > BATCH || proof.length % SIZE || (fullBatch && proof.length !== BATCH) || this.records.length + proof.length / SIZE > LIMIT) throw new ServerKeyError()
      for (let offset = 0; offset < proof.length; offset += SIZE) {
        const raw = proof.slice(offset, offset + SIZE), next = await advance(this.end, raw), name = base64(next.key)
        if (this.seen.has(name)) throw new ServerKeyError()
        this.seen.add(name); this.end = next; this.records.push(raw)
      }
    } catch { this.#invalid = true; throw new ServerKeyError() }
  }
  assertValid(): void { if (this.#invalid) throw new ServerKeyError() }
  commit(): Promise<void> { return this.trust.commit(this) }
}
