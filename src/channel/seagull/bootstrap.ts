import { CONTROL_PREFIX } from '../../protocol.js'
import { base64, boundedString, HANDSHAKE_LIMIT, integer, record } from '../../bytes.js'
import { ConnectionError, ServerKeyError, checkSignal, asError } from '../../errors.js'
import type { SeagullConnectionConfig, SeagullTransportConfig } from './config.js'
import { confirmFormats, requestedFormats } from './format-policy.js'
import { channelTelemetry, noopChannelTelemetry } from '../telemetry.js'
import { channelLogger } from '../logger.js'
import { WireCodec } from '../../wire.js'
import type { MutableSessionInfo } from './session.js'
import type { FrameChannel, ChannelDriver } from './internal/transport.js'
import { protect } from './internal/protection.js'
import type { ProtectedChannel } from './internal/protection.js'
import type { RotationTrust } from './internal/rotation.js'
import { waitFor } from '../../wait.js'
import { deleteTicket, readTicket, storeTicket } from './internal/resumption.js'
import type { ResumeTicket } from './internal/resumption.js'

function resumptionEnabled(config: SeagullTransportConfig): boolean {
  return !config.protection && !config.transports && config.enableResumption !== false && typeof indexedDB !== 'undefined'
}
function resumptionStorageKey(config: SeagullTransportConfig): string {
  return [new URL(config.url!).origin, config.serverKeyID, config.resumptionScope ?? 'default', base64(config.serverPublicKey as Uint8Array), ...(config.serverMLDSAPublicKey ? ['v6', base64(config.serverMLDSAPublicKey as Uint8Array)] : [])].join('|')
}
export async function clearResumption(config: SeagullTransportConfig): Promise<void> {
  if (config.url && !config.protection && !config.transports) await deleteTicket(resumptionStorageKey(config))
}
const validRole = (role: string) => /^[A-Za-z][A-Za-z0-9_.-]{0,63}$/.test(role)

/** Establishes one authenticated Seagull session before exposing it to RPC. */
export async function bootstrapSeagull(config: SeagullConnectionConfig, transports: readonly ChannelDriver[], trust: RotationTrust | undefined, signal: AbortSignal): Promise<{socket:FrameChannel; frames:ProtectedChannel; codec:WireCodec; info:MutableSessionInfo; role:string; args:Record<string, unknown>; driver:ChannelDriver}> {
      const enabled = resumptionEnabled(config)
      const scope = enabled ? resumptionStorageKey(config) : ''
      let ticket: ResumeTicket | undefined
      if (enabled) {
        try { ticket = await waitFor(readTicket(scope), signal, 1500) }
        catch { /* Storage can be blocked; ordinary authenticated handshake still works. */ }
      }
      const attempts = ticket ? 2 : 1
      for (let index = 0; index < attempts; index++) {
        const telemetry = channelTelemetry(config.telemetry)
        const started = telemetry === noopChannelTelemetry ? 0 : performance.now()
        let socket: FrameChannel | undefined
        const driver = transports.find(d => d.bootstrap)!
        let protectedChannel: ProtectedChannel | undefined
        let offered: WireCodec | undefined, selected: WireCodec | undefined
        try {
          offered = await WireCodec.forChannel(signal, config.wasmURL, false)
          checkSignal(signal)
          const opening = driver.bootstrap!(signal)
          try { socket = await waitFor(opening, signal, 8000) }
          catch (error) { void opening.then(channel => channel.close(), () => {}); throw error }
          const result = await protect(config, socket, signal, offered.compression.hash, trust, ticket)
          const frames = protectedChannel = result.frames
          const {selected: hash, resumed} = result
          checkSignal(signal)
          // Bootstrap stays uncompressed until the server accepts the mode.
          selected = offered
          const acquiring = config.credentials()
          let credentials: Uint8Array
          try { credentials = await waitFor(acquiring, signal, 8000) }
          catch (error) { void acquiring.then(value => value.fill(0), () => {}); throw error }
          try {
            if (credentials.length > 8192) throw new Error('Credentials exceed the size limit')
            const sealed = await frames.seal(selected.encode({ fn: (CONTROL_PREFIX + 'bootstrap'),
              args: { ...requestedFormats(config), Credentials: credentials, CancelRPC:true, Profiles: transports.filter(d => d === driver || d.accept).map(d => d.id),
                ...(enabled ? {ResumeRequested: true} : {}) }, error: null }))
            checkSignal(signal); await socket.send(sealed)
          } finally { credentials.fill(0) }
          const readyFrame = await waitFor(socket.read(), signal, 8000)
          if (typeof readyFrame === 'string') throw new Error('Bootstrap requires a binary response')
          const ready = selected.decode(await frames.open(readyFrame), HANDSHAKE_LIMIT)
          if (ready.fn !== (CONTROL_PREFIX + 'ready') || ready.id || ready.error !== null) throw new Error('Seagull RPC authorization was not confirmed')
          const args = record(ready.args)
          const compression = confirmFormats(config, args)
          selected = await WireCodec.forChannel(signal, config.wasmURL, compression !== 'off', undefined, {serializer:config.serializer, compressor:config.compressor})
          offered.close()
          offered = undefined
          const role = boundedString(args.Role, 64)
          if (!validRole(role)) throw new Error('Invalid initial session role')
          const info: MutableSessionInfo = { compression, sessionID: boundedString(args.SessionID), channelID: boundedString(args.ChannelID), activeTransport: driver.id, dictionaryHash: hash, resumed, role, ...(typeof args.WSServerIP === 'string' && args.WSServerIP.length ? { wsServerIP: boundedString(args.WSServerIP, 128) } : {}) }
          checkSignal(signal); checkSignal(socket.signal)
          // Server ticket validation does not depend on local storage availability.
          if (enabled && [args.ResumeID, args.ResumeSecret, args.ResumeExpiresAt].some(value => value !== undefined)) {
            const secret = args.ResumeSecret
            try {
              const id = boundedString(args.ResumeID)
              const expires = Number(integer(args.ResumeExpiresAt, 1n, BigInt(Number.MAX_SAFE_INTEGER)))
              if (!(secret instanceof Uint8Array) || secret.length !== 32 || expires * 1000 <= Date.now()) throw new Error('Invalid Seagull RPC resumption ticket')
              try { await waitFor(storeTicket(scope, ticket?.id, id, secret, expires), signal, 1500) }
              catch { /* Persist failure does not invalidate authenticated connection. */ }
            } finally { if (secret instanceof Uint8Array) secret.fill(0) }
          }
          checkSignal(signal); checkSignal(socket.signal)
          if (telemetry !== noopChannelTelemetry) telemetry.record({name:'channel.bootstrap', durationMs:performance.now()-started, attributes:{transport:driver.id, outcome:'success'}})
          const output = {socket, frames, codec:selected, info, role, args, driver}
          selected = undefined; offered = undefined; protectedChannel = undefined
          return output
        } catch (error) {
          if (telemetry !== noopChannelTelemetry) telemetry.record({name:'channel.bootstrap', durationMs:performance.now()-started, attributes:{transport:driver.id, outcome:'error'}})
          channelLogger(config.logger).log({level:'warn', message:'Channel bootstrap failed', attributes:{transport:driver.id}})
          socket?.close(asError(error))
          if (!ticket || signal.aborted || error instanceof ServerKeyError ||
              (error instanceof Error && error.name === 'AbortError')) throw error
          // An unusable ticket allows one fresh authentication attempt within the original deadline.
          try { await waitFor(deleteTicket(scope, ticket.id), signal, 1500) } catch { /* best effort */ }
          ticket = undefined
        } finally {
          protectedChannel?.close?.(); selected?.close(); offered?.close()
        }
      }
      throw new ConnectionError('Seagull RPC connection attempts exhausted')
}
