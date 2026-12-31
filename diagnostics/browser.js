import {RpcClient} from '../src/index.js'
import {SeagullChannel} from '../src/channel/seagull/index.js'

// Opt-in local diagnostics, excluded from the production bundle.
const peers = []
let trace
let rawPC, rawDC, rawWS, rpcWS, rpcRTC
const nativeSend = RTCDataChannel.prototype.send
const NativePC = RTCPeerConnection
class Samples {
  count = 0; sum = 0; max = 0; values = []
  add(value) { this.sum += value; this.max = Math.max(this.max,value); this.values[this.count++ % 20000] = value }
  result() {
    const values = [...this.values].sort((a,b)=>a-b)
    const at = q => values[Math.floor((values.length-1)*q)] ?? 0
    return {count:this.count,mean:this.sum/(this.count||1),p50:at(.5),p95:at(.95),p99:at(.99),max:this.max,sampleWindow:'last 20000'}
  }
}
const bytesOf = data => typeof data === 'string' ? new TextEncoder().encode(data).length : data.byteLength ?? data.size ?? 0
function observeChannel(channel) {
  channel.addEventListener('bufferedamountlow',()=>{
    if (trace && trace.label === channel.label) {trace.lowEvents++;trace.lastLow=performance.now()}
  })
}
window.RTCPeerConnection = new Proxy(NativePC, {construct(target,args){
  const pc = Reflect.construct(target,args)
  peers.push(pc)
  pc.addEventListener('datachannel',event=>observeChannel(event.channel))
  return pc
}})
RTCDataChannel.prototype.send = function(data) {
  const active = trace?.label === this.label ? trace : undefined
  const started = performance.now()
  if (active) {
    if (active.lastSend !== undefined) active.sendGaps.add(started-active.lastSend)
    if (active.lastLow !== undefined) {active.refillDelay.add(started-active.lastLow);active.lastLow=undefined}
    active.lastSend=started;active.sends++;active.sentBytes+=bytesOf(data)
    active.maxBuffered=Math.max(active.maxBuffered,this.bufferedAmount)
    const size=bytesOf(data);active.sizes[size]=(active.sizes[size]||0)+1
  }
  nativeSend.call(this,data)
  if (active) {active.sendCallMS+=performance.now()-started;active.maxBuffered=Math.max(active.maxBuffered,this.bufferedAmount)}
}
function nextTask() {
  return new Promise(resolve=>{const channel=new MessageChannel();channel.port1.onmessage=()=>{channel.port1.close();channel.port2.close();resolve()};channel.port2.postMessage(0)})
}
function timeout(promise,ms=30000) {
  let timer
  return Promise.race([promise,new Promise((_,reject)=>{timer=setTimeout(()=>reject(new Error('Diagnostic timeout')),ms)})]).finally(()=>clearTimeout(timer))
}
async function rtcStats(pc) {
  if (!pc || pc.connectionState!=='connected') return {supported:false}
  try {
    const stats = await pc.getStats()
    return {supported:true,maxMessageSize:pc.sctp?.maxMessageSize,
      reports:[...stats.values()].filter(row=>['transport','candidate-pair','local-candidate','remote-candidate','data-channel','sctp-transport'].includes(row.type)).map(row=>({...row}))}
  } catch(error) {return {supported:false,error:String(error)}}
}
async function openRawDC(base) {
  const pc = new RTCPeerConnection({iceServers:[]})
  const dc = pc.createDataChannel('diagnostic',{ordered:true})
  observeChannel(dc);dc.binaryType='arraybuffer'
  const opened = new Promise((resolve,reject)=>{dc.onopen=resolve;dc.onerror=reject})
  const gathered = new Promise(resolve=>pc.addEventListener('icegatheringstatechange',()=>{if(pc.iceGatheringState==='complete')resolve() }))
  await pc.setLocalDescription(await pc.createOffer())
  if(pc.iceGatheringState!=='complete')await timeout(gathered)
  const answer=await (await fetch(base+'/diagnostic/dc',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(pc.localDescription)})).json()
  await pc.setRemoteDescription(answer);await timeout(opened)
  rawPC=pc;rawDC=dc
}
export async function setup(config) {
  await openRawDC(config.http)
  rawWS = new WebSocket(config.url.replace('/rpc','/diagnostic/ws'));rawWS.binaryType='arraybuffer'
  await timeout(new Promise((resolve,reject)=>{rawWS.onopen=resolve;rawWS.onerror=reject}))
  const clientConfig={url:config.url,serverPublicKey:config.pub,serverKeyID:'fixture'}
  const credentials = new TextEncoder().encode('fixture-token')
  rpcWS = new RpcClient({channel: new SeagullChannel({...clientConfig,enableWebRTC:false}), credentials, timeoutMs:30000})
  rpcRTC = new RpcClient({channel: new SeagullChannel({...clientConfig,enableWebRTC:true,iceServers:[{urls:'stun:127.0.0.1:9'}]}), credentials, timeoutMs:30000})
  await rpcWS.connect();await rpcRTC.connect()
  const start=performance.now()
  while(rpcRTC.session?.activeTransport!=='webrtc') {
    if(performance.now()-start>20000)throw new Error('Seagull WebRTC cutover timeout')
    await new Promise(resolve=>setTimeout(resolve,20))
  }
  return {userAgent:navigator.userAgent,hardwareConcurrency:navigator.hardwareConcurrency,raw:await rtcStats(rawPC),rpc:await rtcStats(peers.find(pc=>pc!==rawPC&&pc.connectionState==='connected'))}
}
async function runRaw(config) {
  const socket=config.transport==='webrtc'?rawDC:rawWS
  const payload=crypto.getRandomValues(new Uint8Array(config.chunk))
  let bytes=0,messages=0,lastReceive
  const receives=new Samples()
  let ready,done,fail
  const readyWait=new Promise(resolve=>{ready=resolve})
  const completed=new Promise((resolve,reject)=>{done=resolve;fail=reject})
  const onMessage=event=>{
    if(typeof event.data==='string') {
      const message=JSON.parse(event.data)
      if(message.kind==='ready')ready()
      if(message.kind==='done')done(message.server)
    } else {
      const now=performance.now();if(lastReceive!==undefined)receives.add(now-lastReceive);lastReceive=now
      bytes+=event.data.byteLength;messages++
    }
  }
  const onClose=()=>fail(new Error('Raw transport closed'))
  socket.addEventListener('message',onMessage);socket.addEventListener('close',onClose)
  if(config.transport==='webrtc')socket.bufferedAmountLowThreshold=config.low
  let waits=0,waitMS=0
  const started=performance.now()
  socket.send(JSON.stringify({kind:'start',direction:config.direction,durationMs:config.durationMs,chunk:config.chunk,high:config.high,low:config.low}))
  try {
    if(config.direction==='upload') {
      await timeout(readyWait)
      const until=performance.now()+config.durationMs
      while(performance.now()<until) {
        if(socket.bufferedAmount>=config.high) {
          const waitStart=performance.now();waits++
          if(config.transport==='webrtc') {
            await timeout(new Promise((resolve,reject)=>{
              const low=()=>{cleanup();resolve()};const close=()=>{cleanup();reject(new Error('DC closed'))}
              const cleanup=()=>{socket.removeEventListener('bufferedamountlow',low);socket.removeEventListener('close',close)}
              socket.addEventListener('bufferedamountlow',low);socket.addEventListener('close',close)
              if(socket.bufferedAmount<config.high)low()
            }))
          } else while(socket.bufferedAmount>=config.high)await nextTask()
          if(config.refillTimerMS)await new Promise(resolve=>setTimeout(resolve,config.refillTimerMS))
          waitMS+=performance.now()-waitStart
          continue
        }
        socket.send(payload)
      }
      socket.send(JSON.stringify({kind:'finish'}))
    }
    const server=await timeout(completed,config.durationMs+30000)
    const durationMs=performance.now()-started
    if(config.direction==='upload'){bytes=server.bytes;messages=server.messages}
    return {bytes,messages,durationMs,mbps:bytes*8/durationMs/1000,waits,waitMS,receiveGapsMS:receives.result(),server}
  } finally {socket.removeEventListener('message',onMessage);socket.removeEventListener('close',onClose)}
}
async function runRPC(config) {
  const client=config.transport==='webrtc'?rpcRTC:rpcWS
  if(client.session?.activeTransport!==(config.transport==='webrtc'?'webrtc':'ws'))throw new Error('Unexpected Seagull transport')
  const payload=crypto.getRandomValues(new Uint8Array(config.chunk))
  const latency=new Samples();const gaps=new Samples()
  const started=performance.now(),until=started+config.durationMs
  let bytes=0,messages=0,lastStart
  await Promise.all(Array.from({length:config.depth??1},async()=>{
    while(performance.now()<until) {
      const begin=performance.now();if(lastStart!==undefined)gaps.add(begin-lastStart);lastStart=begin
      const result=config.direction==='upload'
        ? await client.call('PerfService.Upload',{Data:payload})
        : await client.call('PerfService.Download',{Size:config.chunk})
      const size=config.direction==='upload'?Number(result.Received):result.Data.length
      if(size!==config.chunk)throw new Error('Incomplete diagnostic RPC')
      bytes+=size;messages++;latency.add(performance.now()-begin)
    }
  }))
  const durationMs=performance.now()-started
  return {bytes,messages,durationMs,mbps:bytes*8/durationMs/1000,rpcLatencyMS:latency.result(),rpcStartGapsMS:gaps.result()}
}
export async function runCase(config) {
  const pc=config.transport==='webrtc'?(config.layer==='raw'?rawPC:peers.find(pc=>pc!==rawPC&&pc.connectionState==='connected')):undefined
  const stats=[]
  trace={label:config.transport==='webrtc'?(config.layer==='raw'?'diagnostic':'seagull'):undefined,sends:0,sentBytes:0,sendCallMS:0,maxBuffered:0,lowEvents:0,sizes:{},sendGaps:new Samples(),refillDelay:new Samples()}
  const active=trace
  const eventLoop=new Samples();let previous=performance.now()
  const loop=setInterval(()=>{const now=performance.now();eventLoop.add(Math.max(0,now-previous-20));previous=now},20)
  let sampling=false
  const takeStats=async()=>{if(sampling)return;sampling=true;try{stats.push({time:performance.now(),...await rtcStats(pc)})}finally{sampling=false}}
  await takeStats();const statsTimer=setInterval(()=>void takeStats(),1000)
  const started=performance.now()
  try {
    const result=await (config.layer==='raw'?runRaw(config):runRPC(config))
    await takeStats()
    return {...config,...result,wallMS:performance.now()-started,dcSend:{applicable:config.transport==='webrtc',sends:active.sends,bytes:active.sentBytes,sendCallMS:active.sendCallMS,maxBuffered:active.maxBuffered,lowEvents:active.lowEvents,sizes:active.sizes,gapsMS:active.sendGaps.result(),refillDelayMS:active.refillDelay.result()},eventLoopDelayMS:eventLoop.result(),stats}
  } finally {trace=undefined;clearInterval(loop);clearInterval(statsTimer)}
}
export function close() {rawDC?.close();rawPC?.close();rawWS?.close();rpcRTC?.close();rpcWS?.close()}
