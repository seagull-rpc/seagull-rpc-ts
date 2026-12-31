import {encode,decode} from '@msgpack/msgpack'
import {Compression} from '../src/compression.js'
import {SecureFrames} from '../src/channel/seagull/internal/crypto.js'
import {WireCodec} from '../src/wire.js'
import {buffer} from '../src/bytes.js'
import type {RpcEnvelope} from '../src/protocol.js'

export const stages=['Copy','MessagePackEncode','MessagePackDecode','Compress','Decompress','AEADEncrypt','AEADDecrypt','SecureFrameRoundtrip','WireEncode','WireDecode','CodecRoundtrip'] as const
export type Kind='random'|'repeated'|'records'
export interface Options {warmMs:number;sampleMs:number;repeats:number}
interface Sample {iterations:number;elapsedMs:number}

/** Uses the same xorshift32 generator and record layout as the Go fixture. */
export function createFixture(kind:Kind,size:number){
 if(!['random','repeated','records'].includes(kind)||!Number.isInteger(size)||size<1024||size>65536)throw new Error('Invalid fixture')
 const data=new Uint8Array(size);let seed=0x12345678
 for(let i=0;i<size;i++){seed^=seed<<13;seed^=seed>>>17;seed^=seed<<5;data[i]=kind==='repeated'?i%17:seed&255}
 const args=kind==='records'?{Rows:Array.from({length:Math.floor(size/128)},(_,i)=>({ID:i,Name:'Матеріал для ізольованого benchmark',Quantity:i%100}))}:{Data:data}
 return {data,args}
}
export function validateOptions(options:Options){
 if(!Number.isFinite(options.warmMs)||options.warmMs<0||options.warmMs>10000||!Number.isFinite(options.sampleMs)||options.sampleMs<1||options.sampleMs>60000||!Number.isInteger(options.repeats)||options.repeats<1||options.repeats>10)throw new Error('Invalid benchmark durations or repeat count')
}
export function summarize(samples:Sample[],workBytes:number){
 if(!samples.length||!Number.isFinite(workBytes)||workBytes<1||samples.some(s=>!Number.isFinite(s.elapsedMs)||s.elapsedMs<=0||!Number.isInteger(s.iterations)||s.iterations<1))throw new Error('Invalid benchmark samples')
 const values=samples.map(s=>s.elapsedMs*1e6/s.iterations).sort((a,b)=>a-b)
 const medianNs=values.length%2?values[Math.floor(values.length/2)]!:(values[values.length/2-1]!+values[values.length/2]!)/2
 return {medianNs,minNs:values[0]!,maxNs:values.at(-1)!,mbps:workBytes*8000/medianNs}
}

export interface CaseConfig {kind:Kind;size:number;stage:typeof stages[number];dictionary?:number[];wasmURL?:string}
let sink:unknown

/** Measures production components without sockets or the session dispatcher. Setup and correctness checks run outside the timed section. */
export async function runCase(config:CaseConfig,options:Options){
 validateOptions(options)
 const {data,args}=createFixture(config.kind,config.size)
 const dictionary=config.dictionary?.length?Uint8Array.from(config.dictionary):undefined
 const compression=await Compression.create(dictionary,config.wasmURL)
 const codec=await WireCodec.create(dictionary,config.wasmURL)
 try{
  const message:RpcEnvelope={id:1n,fn:'Benchmark.Echo',args,error:null}
  const packed=encode(message,{useBigInt64:true}),compressed=compression.compress(packed)
  const encoded=codec.encode(message)
  const root=crypto.getRandomValues(new Uint8Array(32))
  const tx=await SecureFrames.create(root,true),rx=await SecureFrames.create(root,false)
  const key=await crypto.subtle.importKey('raw',buffer(root),'AES-GCM',false,['encrypt','decrypt'])
  root.fill(0)
  const nonce=new Uint8Array(12),header=new Uint8Array(10)
  const ciphertext=await crypto.subtle.encrypt({name:'AES-GCM',iv:buffer(nonce),additionalData:buffer(header)},key,buffer(packed))
  let sequence=0n
  // The raw encryption benchmark varies the nonce. The decryption benchmark reuses ciphertext only for measurement.
  const operations:Record<typeof stages[number],{async:boolean;run:()=>unknown}>={
   Copy:{async:false,run:()=>data.slice()},
   MessagePackEncode:{async:false,run:()=>encode(message,{useBigInt64:true})},
   MessagePackDecode:{async:false,run:()=>decode(packed,{useBigInt64:true})},
   Compress:{async:false,run:()=>compression.compress(packed)},
   Decompress:{async:false,run:()=>compression.decompress(compressed)},
   AEADEncrypt:{async:true,run:()=>{new DataView(nonce.buffer).setBigUint64(4,++sequence);return crypto.subtle.encrypt({name:'AES-GCM',iv:buffer(nonce),additionalData:buffer(header)},key,buffer(packed))}},
   AEADDecrypt:{async:true,run:()=>crypto.subtle.decrypt({name:'AES-GCM',iv:new Uint8Array(12),additionalData:buffer(header)},key,ciphertext)},
   SecureFrameRoundtrip:{async:true,run:async()=>rx.open(await tx.seal(encoded))},
   WireEncode:{async:false,run:()=>codec.encode(message)},
   WireDecode:{async:false,run:()=>codec.decode(encoded)},
   CodecRoundtrip:{async:true,run:async()=>codec.decode(await rx.open(await tx.seal(codec.encode(message))))},
  }
  const received=codec.decode(await rx.open(await tx.seal(encoded)))
  if(config.kind==='records'){
   const rows=(received.args as {Rows:unknown[]}).Rows
   if(rows.length!==Math.floor(config.size/128))throw new Error('Incomplete record round trip')
  }else{
   const bytes=(received.args as {Data:Uint8Array}).Data
   if(bytes.length!==data.length||bytes.some((v,i)=>v!==data[i]))throw new Error('Incomplete binary round trip')
  }
  const operation=operations[config.stage]
  if(!operation)throw new Error('Unknown benchmark stage')
  const measure=async(ms:number):Promise<Sample>=>{
   let iterations=0
   const started=performance.now()
   // Read the clock once per batch. Synchronous stages run without an await on each operation.
   do{
    if(operation.async){for(let n=0;n<16;n++){sink=await operation.run();iterations++}}
    else{for(let n=0;n<16;n++){sink=operation.run();iterations++}}
   }while(performance.now()-started<ms)
   return {iterations,elapsedMs:performance.now()-started}
  }
  if(options.warmMs)await measure(options.warmMs)
  const samples:Sample[]=[]
  for(let repeat=0;repeat<options.repeats;repeat++){
   await new Promise(resolve=>setTimeout(resolve,0))
   samples.push(await measure(options.sampleMs))
  }
  if(sink===undefined)throw new Error('The benchmark did not execute the operation')
  const workBytes=config.stage==='Copy'?data.length:packed.length
  return {kind:config.kind,size:config.size,stage:config.stage,workBytes,packedBytes:packed.length,compressedBytes:compressed.length,wireBytes:encoded.length,samples,...summarize(samples,workBytes)}
 }finally{compression.close();codec.close()}
}
