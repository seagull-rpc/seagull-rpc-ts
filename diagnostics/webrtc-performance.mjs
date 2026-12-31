import {mkdtemp,writeFile,mkdir,rm} from 'node:fs/promises'
import {tmpdir,cpus,totalmem} from 'node:os'
import {join,resolve,dirname} from 'node:path'
import {fileURLToPath} from 'node:url'
import {execFile} from 'node:child_process'
import {promisify} from 'node:util'
import {build} from 'vite'
import {chromium} from 'playwright-core'
import {startFixture} from '../test/helpers.ts'

const root=fileURLToPath(new URL('../../seagull-rpc/',import.meta.url))
const seconds=Number(process.env.SEAGULL_PERF_SECONDS??15)
const warmSeconds=Number(process.env.SEAGULL_PERF_WARM_SECONDS??3)
if(!Number.isFinite(seconds)||seconds<.1||seconds>60||!Number.isFinite(warmSeconds)||warmSeconds<.1||warmSeconds>60)throw new Error('Diagnostic duration must be 0.1..60 seconds')
const short=process.env.SEAGULL_PERF_SMOKE==='1'
const output=resolve(process.argv[2]??join(root,'docs/tasks/artifacts/seagull_webrtc_performance.json'))
const temp=await mkdtemp(join(tmpdir(),'seagull-perf-'))
let fixture,browser,page,cdp
const report={status:'running',startedAt:new Date().toISOString(),timeZone:'Europe/Kyiv',scope:'local loopback, same Chrome process and same Go fixture; no WAN or production claims',seconds,warmSeconds,smoke:short,observabilityNotes:['Raw Go sender uses explicit watermarks and OnMessage; production Go carrier uses detached stream without explicit watermarks.', 'dcSend/refill metrics describe browser outgoing direction, including requests/controls on download.', 'Pion SCTP time series is raw-only. Pion v4.2.20 Stats() does not populate UnackData; serialized zero is not an in-flight-byte measurement.', 'JS percentiles use last20000 samples; Go gaps first10000. One fixed-order run has no confidence intervals.', 'Chrome headless disables background timer throttling; this does not test OS/browser background suspension.'],host:{platform:process.platform,node:process.version,gomaxprocsEnv:process.env.GOMAXPROCS??null,cpu:cpus()[0]?.model,logicalCPUs:cpus().length,memoryBytes:totalmem()},rows:[]}
const stringify=value=>JSON.stringify(value,(_key,value)=>typeof value==='bigint'?value.toString():value,2)
async function save(){await mkdir(dirname(output),{recursive:true});await writeFile(output,stringify(report)+'\n')}
const configurations=[]
for(const layer of ['raw','rpc'])for(const chunk of (short?[16384]:[4096,16384,32768,65536]))for(const direction of ['upload','download'])for(const transport of ['websocket','webrtc'])configurations.push({layer,chunk,direction,transport,depth:1,high:262144,low:131072,experiment:'baseline'})
if(!short){
 for(const direction of ['upload','download'])for(const transport of ['websocket','webrtc'])configurations.push({layer:'rpc',chunk:16384,direction,transport,depth:8,high:262144,low:131072,experiment:'pipeline-depth-8'})
 for(const direction of ['upload','download'])for(const [high,low]of [[65536,32768],[1048576,524288]])configurations.push({layer:'raw',chunk:16384,direction,transport:'webrtc',depth:1,high,low,experiment:'watermark-sweep'})
 configurations.push({layer:'raw',chunk:16384,direction:'upload',transport:'webrtc',depth:1,high:262144,low:131072,refillTimerMS:4,experiment:'controlled-refill-delay-4ms'})
}
async function cpu(){return page.evaluate(()=>fetch('/diagnostic/runtime').then(r=>r.json()))}
async function browserCPU(){const data=await cdp.send('Performance.getMetrics');return Object.fromEntries(data.metrics.map(v=>[v.name,v.value]))}
function conclusions(rows){
 const notes=[]
 const baseline=(layer,direction,transport,chunk=16384)=>rows.find(r=>r.layer===layer&&r.direction===direction&&r.transport===transport&&r.chunk===chunk&&r.experiment==='baseline'&&!r.error)
 for(const row of rows.filter(r=>r.experiment==='pipeline-depth-8'&&!r.error)){
  const original=baseline('rpc',row.direction,row.transport)
  if(original)notes.push({kind:'rpc-inflight',transport:row.transport,direction:row.direction,ratio:row.mbps/original.mbps,evidence:`depth1 ${original.mbps.toFixed(2)} → depth8 ${row.mbps.toFixed(2)} Mbps`,interpretation:row.mbps/original.mbps>1.3?'With one outstanding RPC, local throughput was lower. Increasing the number of in-flight calls improved throughput.':'Increasing the number of in-flight calls made little difference. This test alone cannot establish the cause.'})
 }
 for(const row of rows.filter(r=>r.experiment==='watermark-sweep'&&!r.error)){
  const original=baseline('raw',row.direction,'webrtc')
  if(original)notes.push({kind:'buffer-watermark',direction:row.direction,high:row.high,low:row.low,ratio:row.mbps/original.mbps,evidence:`256/128KiB ${original.mbps.toFixed(2)} → ${row.high/1024}/${row.low/1024}KiB ${row.mbps.toFixed(2)} Mbps`,interpretation:'The controlled change to the raw DataChannel queue shows sensitivity to buffering. It does not establish the cause of the full Seagull gap.'})
 }
 const delayed=rows.find(r=>r.experiment==='controlled-refill-delay-4ms'&&!r.error),original=baseline('raw','upload','webrtc')
 if(delayed&&original)notes.push({kind:'refill-scheduling',ratio:delayed.mbps/original.mbps,evidence:`event refill ${original.mbps.toFixed(2)} → +4ms ${delayed.mbps.toFixed(2)} Mbps`,interpretation:'The added timer is a separate experiment. Production has no per-chunk timer.'})
 notes.push({kind:'attribution-boundary',interpretation:'These measurements alone cannot attribute the result to the network or CPU. getStats reports candidate-pair RTT, while SCTP has its own RTT. availableOutgoingBitrate is an RTP estimate. Sender and receiver throughput are measured separately.'})
 return notes
}
function html(){
 const esc=value=>String(value??'').replace(/[&<>\"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','\"':'&quot;'}[c]))
 const rows=report.rows.map(row=>`<tr><td>${esc(row.layer)}</td><td>${esc(row.transport)}</td><td>${esc(row.direction)}</td><td>${row.chunk/1024}</td><td>${esc(row.experiment)}${row.experiment==='watermark-sweep'?' '+row.high/1024+'/'+row.low/1024+'KiB':''}</td><td>${row.error?esc(row.error):row.mbps.toFixed(2)}</td><td>${row.error?'':(row.bytes/1048576).toFixed(1)}</td><td>${row.error?'':row.transport==='webrtc'&&row.dcSend.gapsMS.count>0?row.dcSend.gapsMS.p99.toFixed(3):'—'}</td><td>${row.error?'':row.eventLoopDelayMS.max.toFixed(2)}</td></tr>`).join('')
 return `<!doctype html><meta charset="utf-8"><title>Seagull WebRTC diagnostics</title><style>body{font:15px system-ui;margin:28px;color:#17263c}table{border-collapse:collapse;width:100%}th,td{border:1px solid #cad3df;padding:7px;text-align:left}th{background:#eaf0f7}.scroll{overflow:auto}p{max-width:1000px}</style><h1>Local WebRTC and WebSocket measurements</h1><p>${esc(report.scope)}. Warm-up ${warmSeconds} s, measurement ${seconds} s. ${esc(report.status)}.</p><h2>Interpretation and limitations</h2>${(report.conclusions??[]).map(v=>`<p><b>${esc(v.kind)}:</b> ${esc(v.evidence)}. ${esc(v.interpretation)}</p>`).join('')}<div class="scroll"><table><thead><tr><th>Path</th><th>Transport</th><th>Direction relative to browser</th><th>KiB</th><th>Experiment</th><th>Receiver Mbps</th><th>MiB</th><th>DC send gap p99 ms</th><th>Event-loop max delay ms</th></tr></thead><tbody>${rows}</tbody></table></div><p>The accompanying JSON includes full getStats data, Pion SCTP time series, CPU metrics, send and refill gaps, and byte and time counters. For Seagull, KiB is the application payload size and the carrier uses its standard 16 KiB. For raw tests, KiB is the SCTP message size.</p>`
}
try{
 console.log("Build diagnostic bundle")
 await build({configFile:false,logLevel:'error',build:{outDir:temp,emptyOutDir:false,lib:{entry:fileURLToPath(new URL('./browser.js',import.meta.url)),formats:['es'],fileName:()=> 'performance.js'}}})
 console.log("Start local Go fixture")
 fixture=await startFixture(false,temp,true,{performance:true})
 browser=await chromium.launch({executablePath:process.env.SEAGULL_CHROME??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox','--disable-background-timer-throttling']})
 page=await browser.newPage();await page.goto(fixture.http+'/test')
 cdp=await page.context().newCDPSession(page);await cdp.send('Performance.enable')
 console.log("Connect raw/WS/Seagull channels")
 report.browser=await page.evaluate(async config=>{window.perf=await import('/browser/performance.js');return window.perf.setup(config)},{http:fixture.http,url:fixture.url,pub:fixture.pub})
 const versions=await promisify(execFile)('go',['list','-m','github.com/pion/webrtc/v4','github.com/pion/datachannel','github.com/pion/sctp'],{cwd:root,env:{...process.env,GOWORK:'off'}})
 report.modules=versions.stdout.trim().split('\n');await save()
 for(let index=0;index<configurations.length;index++){
  const config=configurations[index]
  console.log(`[${index+1}/${configurations.length}] ${config.layer} ${config.transport} ${config.direction} ${config.chunk/1024}KiB ${config.experiment}`)
  try{
   await page.evaluate(config=>window.perf.runCase(config),{...config,durationMs:warmSeconds*1000})
   const startCPU=await cpu(),startBrowser=await browserCPU()
   const result=await page.evaluate(config=>window.perf.runCase(config),{...config,durationMs:seconds*1000})
   const endCPU=await cpu(),endBrowser=await browserCPU()
   result.processCPU={goSeconds:(endCPU.userSeconds+endCPU.systemSeconds)-(startCPU.userSeconds+startCPU.systemSeconds),browserTaskSeconds:endBrowser.TaskDuration-startBrowser.TaskDuration,browserScriptSeconds:endBrowser.ScriptDuration-startBrowser.ScriptDuration,goBefore:startCPU,goAfter:endCPU}
   report.rows.push(result)
   console.log(`  ${result.mbps.toFixed(2)} Mbps ${(result.bytes/1048576).toFixed(1)}MiB p99 gap=${result.dcSend.gapsMS.p99.toFixed(3)}ms max queued=${result.dcSend.maxBuffered}`)
  }catch(error){report.rows.push({...config,error:String(error)});console.log('  FAILED '+error)}
  report.conclusions=conclusions(report.rows);await save()
 }
 report.status=report.rows.some(row=>row.error)?'completed-with-errors':'completed'
 report.finishedAt=new Date().toISOString();await save();await writeFile(output.replace(/\.json$/,'.html'),html())
 console.log(`Report: ${output}`)
 if(report.rows.some(row=>row.error))process.exitCode=1
}finally{
 if(page)await page.evaluate(()=>window.perf?.close()).catch(()=>{})
 await browser?.close();await fixture?.close();await rm(temp,{recursive:true,force:true})
}
