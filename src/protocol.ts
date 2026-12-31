export const CONTROL_PREFIX = '_seagull.control.'

export interface RpcEnvelope {
  id?: bigint
  fn?: string
  traceparent?: string
  tracestate?: string
  budget_us?: number | bigint
  stream_id?: bigint
  reset?: boolean
  args?: unknown
  result?: unknown
  error: { Code: number; Msg: string; Field?: string; ErrorID?: string } | null
}
export interface StoredFile { Hash: string }
export interface UploadMeta { Destination: string; Hash: string; Size: bigint; SHA256: Uint8Array }
export interface UploadRequest { ID: string; Generation: bigint }
export interface UploadBeginRequest { ID: string; Meta: UploadMeta; ChannelID: string }
export interface UploadResumeRequest extends UploadRequest { ChannelID: string; ResumeID: string }
export interface UploadChunk extends UploadRequest { Offset: bigint; Data: Uint8Array }
export interface UploadState extends UploadRequest {
  Offset: bigint
  ChunkSize: number
  ChannelID: string
  Stream: boolean
  Complete: boolean
  File: StoredFile
}
