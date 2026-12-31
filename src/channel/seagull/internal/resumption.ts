import { boundedString, utf8 } from '../../../bytes.js'

/**
 * Only a non-extractable WebCrypto HMAC key is persisted. AES-GCM transport
 * keys and sequence numbers are always fresh per connection and never stored.
 */
export interface ResumeTicket {
  id: string
  key: CryptoKey
  expiresAt: number
}

const databaseName = 'seagull-resumption-v1'
const storeName = 'tickets'

function available(): boolean { return typeof indexedDB !== 'undefined' && typeof crypto?.subtle !== 'undefined' }

async function openDatabase(): Promise<IDBDatabase | undefined> {
  if (!available()) return undefined
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(databaseName, 1)
    request.onupgradeneeded = () => request.result.createObjectStore(storeName)
    request.onerror = () => reject(request.error)
    request.onblocked = () => reject(new Error('Seagull RPC resumption storage is blocked'))
    request.onsuccess = () => resolve(request.result)
  })
}

export async function readTicket(scope: string): Promise<ResumeTicket | undefined> {
  const database = await openDatabase()
  if (!database) return undefined
  try {
    return await new Promise<ResumeTicket | undefined>((resolve, reject) => {
      const tx = database.transaction(storeName, 'readwrite'), store = tx.objectStore(storeName)
      const request = store.get(scope)
      let valid: ResumeTicket | undefined
      request.onsuccess = () => {
        const ticket: unknown = request.result
        if (ticket === undefined) return
        const value = ticket as ResumeTicket | null
        const algorithm = value?.key instanceof CryptoKey ? value.key.algorithm as HmacKeyAlgorithm : undefined
        if (!value || typeof value !== 'object' || typeof value.id !== 'string' || value.id.length < 1 || utf8(value.id).length > 128 ||
            !Number.isSafeInteger(value.expiresAt) || value.expiresAt * 1000 <= Date.now() ||
            !(value.key instanceof CryptoKey) || value.key.extractable || algorithm?.name !== 'HMAC' ||
            algorithm.hash?.name !== 'SHA-256' || algorithm.length !== 256 || !value.key.usages.includes('sign')) {
          store.delete(scope)
        } else valid = value
      }
      tx.onerror = () => { /* onabort reports the error */ }
      tx.onabort = () => reject(tx.error)
      tx.oncomplete = () => resolve(valid)
    })
  } finally { database.close() }
}

export async function storeTicket(
  scope: string, previousID: string | undefined, id: string, secret: Uint8Array, expiresAt: number,
): Promise<void> {
  boundedString(id)
  if (!(secret instanceof Uint8Array) || secret.length !== 32 ||
      !Number.isSafeInteger(expiresAt) || expiresAt * 1000 <= Date.now()) {
    throw new Error('Invalid Seagull RPC resumption ticket')
  }
  const owned = Uint8Array.from(secret)
  let database: IDBDatabase | undefined
  try {
    database = await openDatabase()
    if (!database) return
    const key = await crypto.subtle.importKey('raw', owned, {name: 'HMAC', hash: 'SHA-256'}, false, ['sign'])
    const db = database
    await new Promise<void>((resolve, reject) => {
      const tx = db.transaction(storeName, 'readwrite')
      const store = tx.objectStore(storeName)
      const current = store.get(scope)
      current.onsuccess = () => {
        const active = current.result as ResumeTicket | undefined
        // A concurrent tab must not overwrite a newer rotated ticket.
        if (active?.id === previousID || (previousID === undefined && !active)) {
          store.put({id, expiresAt, key} satisfies ResumeTicket, scope)
        }
      }
      tx.onerror = () => reject(tx.error)
      tx.onabort = () => reject(tx.error)
      tx.oncomplete = () => resolve()
    })
  } finally { owned.fill(0); database?.close() }
}

export async function deleteTicket(scope: string, expectedID?: string): Promise<void> {
  const database = await openDatabase()
  if (!database) return
  try {
    await new Promise<void>((resolve, reject) => {
      const tx = database.transaction(storeName, 'readwrite')
      const store = tx.objectStore(storeName)
      if (expectedID === undefined) store.delete(scope)
      else {
        const current = store.get(scope)
        current.onsuccess = () => { if ((current.result as ResumeTicket | undefined)?.id === expectedID) store.delete(scope) }
      }
      tx.onerror = () => reject(tx.error)
      tx.onabort = () => reject(tx.error)
      tx.oncomplete = () => resolve()
    })
  } finally { database.close() }
}
