import { open } from 'node:fs/promises'
import { integer, MAX_INT64 } from './bytes.js'
import type { UploadSource } from './upload.js'
export { RpcClient } from './client.js'

export interface FileUploadSource extends UploadSource { close(): Promise<void> }
/** openFileSource opens a file. The caller closes the source in a finally block. */
export async function openFileSource(path: string): Promise<FileUploadSource> {
  const file = await open(path, 'r')
  try {
    const stat = await file.stat({ bigint: true })
    if (!stat.isFile()) throw new Error('The upload source must be a regular file')
    const size = integer(stat.size, 0n, MAX_INT64 - 1n)
    let closed = false
    return {
      size,
      async read(offset, length) {
        if (closed) throw new Error('The file source is closed')
        integer(offset, 0n, size)
        if (!Number.isSafeInteger(length) || length < 0 || length > 1048576 || offset + BigInt(length) > size) throw new Error('Invalid file source range')
        const result = new Uint8Array(length)
        let filled = 0
        while (filled < length) {
          const { bytesRead } = await file.read(result, filled, length - filled, offset + BigInt(filled))
          if (!bytesRead) throw new Error('The file changed or ended before its declared size')
          filled += bytesRead
        }
        return result
      },
      async close() { if (closed) return; closed = true; await file.close() },
    }
  } catch (error) { await file.close(); throw error }
}
