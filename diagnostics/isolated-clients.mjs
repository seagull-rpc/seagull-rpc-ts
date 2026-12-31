import {mkdtemp,readFile,writeFile,mkdir,rm} from 'node:fs/promises'
import {tmpdir,cpus,totalmem,platform,arch} from 'node:os'
import {join,resolve,dirname} from 'node:path'
import {fileURLToPath,pathToFileURL} from 'node:url'
import {spawn,execFile} from 'node:child_process'
import {createInterface} from 'node:readline'
import {promisify} from 'node:util'
import {createHash} from 'node:crypto'
import {build} from 'vite'
import {chromium} from 'playwright-core'

const root=fileURLToPath(new URL('../../seagull-rpc/',import.meta.url))
const pkg=fileURLToPath(new URL('../',import.meta.url))
const exec=promisify(execFile)
const options={sizes:[4,16,32,64],warmMs:100,sampleMs:250,repeats:3,runtime:'both',output:join(root,'docs/tasks/artifacts/seagull_isolated_clients'),dictionary:''}
for(let index=2;index<process.argv.length;index++){
 const name=process.argv[index]
 if(name==='--help'){
  console.log('npm run bench:clients -- [--sizes 4,16,32,64] [--sample-ms 250] [--warm-ms 100] [--repeats 3] [--runtime both|go|browser] [--dictionary PATH] [--output PREFIX] [--smoke]')
  process.exit(0)
 }
 if(name==='--smoke'){options.sizes=[4];options.warmMs=10;options.sampleMs=20;options.repeats=1;continue}
 const value=process.argv[++index]
 if(value===undefined)throw new Error('Missing value for '+name)
 if(name==='--sizes')options.sizes=value.split(',').map(Number)
 else if(name==='--sample-ms')options.sampleMs=Number(value)
 else if(name==='--warm-ms')options.warmMs=Number(value)
 else if(name==='--repeats')options.repeats=Number(value)
 else if(name==='--runtime')options.runtime=value
 else if(name==='--output')options.output=resolve(value)
 else if(name==='--dictionary')options.dictionary=resolve(value)
 else throw new Error('Unknown option '+name)
}
if(!options.sizes.length||new Set(options.sizes).size!==options.sizes.length||options.sizes.some(n=>!Number.isInteger(n)||n<1||n>64)||!Number.isInteger(options.sampleMs)||options.sampleMs<1||options.sampleMs>60000||!Number.isInteger(options.warmMs)||options.warmMs<0||options.warmMs>10000||!Number.isInteger(options.repeats)||options.repeats<1||options.repeats>10||!['both','go','browser'].includes(options.runtime))throw new Error('Invalid benchmark configuration')
const output=options.output.replace(/\.(json|html)$/,'')
const dictionary=options.dictionary?await readFile(options.dictionary):undefined
const temp=await mkdtemp(join(tmpdir(),'seagull-isolated-'))
const report={status:'running',startedAt:new Date().toISOString(),scope:'Isolated production components in Go and Chrome. The benchmark excludes sockets, networking, the RPC dispatcher, and application methods. CodecRoundtrip measures one local encode → seal → open → decode cycle.',options:{...options,dictionary:options.dictionary||null},environment:{cpu:cpus()[0]?.model,logicalCPUs:cpus().length,totalMemoryBytes:totalmem(),platform:platform(),arch:arch(),node:process.version,go:(await exec('go',['version'])).stdout.trim(),GOMAXPROCS:process.env.GOMAXPROCS??'default',dictionarySHA256:dictionary?createHash('sha256').update(dictionary).digest('hex'):null},source:{},rows:[],notes:[
 'Setup, fixture generation, WASM initialization, and key import run outside the timer. Go testing.B calibrates and warms up. Chrome warms up before repeated samples.',
 'The default uses no dictionary. --dictionary supplies the same trained dictionary to both clients. Production compression settings apply and Go and WASM may use different levels.',
 'Fixture sizes are nominal. Throughput uses plaintext MessagePack bytes, while Copy uses raw bytes. See workBytes for actual lengths, which can differ between Go and TypeScript.',
 'Go WireDecode includes deferred decoding of typed arguments. In raw MessagePackDecode, Go decodes a native envelope and generic arguments, while TypeScript decodes a generic envelope. CodecRoundtrip measures both local sides.',
 'AEAD measures the native API. SecureFrameRoundtrip measures production framing, padding, counters, and queues. TypeScript AEAD includes ArrayBuffer preparation, as in the production wrapper.',
 'Samples include garbage collection and scheduling noise. Browser allocation bytes per operation are unavailable and recorded as null. Throughput describes local work. Adding or subtracting stage latencies does not produce an exact profile.',
 'Runs always measure Go first, then headless Chrome on this machine with background processes still running. Results are specific to this environment.',
]}
const files=[
 'channel/seagull/internal/diagnostics/client_benchmark_test.go',
 'internal/compress/glob.go', 'internal/compress/zstd.go', 'compression/compression.go',
 'serialization/messagepack.go', 'internal/packet/testutil/testutil.go',
 'internal/seagull/secureframe/frame.go',
 '../seagull-rpc-ts/diagnostics/isolated-client.ts',
 '../seagull-rpc-ts/src/compression.ts', '../seagull-rpc-ts/src/zstd.ts',
 '../seagull-rpc-ts/src/serialization.ts', '../seagull-rpc-ts/src/wire.ts',
 '../seagull-rpc-ts/src/channel/seagull/internal/crypto.ts', '../seagull-rpc-ts/src/bytes.ts',
 'go.mod', '../seagull-rpc-ts/package-lock.json',
]
for(const file of files)report.source[file]=createHash('sha256').update(await readFile(join(root,file))).digest('hex')
try{report.source.revision=(await exec('git',['rev-parse','HEAD'],{cwd:root})).stdout.trim();report.source.dirty=Boolean((await exec('git',['status','--porcelain'],{cwd:root})).stdout.trim())}catch{/* Source hashes remain available outside a Git checkout. */}
const median=values=>{const sorted=[...values].sort((a,b)=>a-b);const mid=Math.floor(sorted.length/2);return sorted.length%2?sorted[mid]:(sorted[mid-1]+sorted[mid])/2}
const escape=value=>String(value??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]))
function html(){
 const rows=report.rows.map(row=>`<tr><td>${escape(row.client)}</td><td>${escape(row.kind)}</td><td>${row.size/1024}</td><td>${escape(row.stage)}</td><td>${row.medianNs===undefined?'—':(row.medianNs/1000).toFixed(2)}</td><td>${row.minNs===undefined?'—':(row.minNs/1000).toFixed(2)+'–'+(row.maxNs/1000).toFixed(2)}</td><td>${row.mbps?.toFixed(2)??'—'}</td><td>${row.allocBytes??'—'}</td><td>${escape(row.error)}</td></tr>`).join('')
 const pairs=report.rows.filter(r=>r.client==='go'&&r.medianNs).map(go=>{const browser=report.rows.find(r=>r.client==='browser'&&r.kind===go.kind&&r.size===go.size&&r.stage===go.stage&&r.medianNs);return browser?`<tr><td>${escape(go.kind)}</td><td>${go.size/1024}</td><td>${escape(go.stage)}</td><td>${(go.medianNs/1000).toFixed(2)}</td><td>${(browser.medianNs/1000).toFixed(2)}</td><td>${(browser.medianNs/go.medianNs).toFixed(2)}×</td></tr>`:''}).join('')
 return `<!doctype html><meta charset="utf-8"><title>Seagull isolated benchmarks</title><style>body{font:15px system-ui;margin:24px;color:#17263c}table{border-collapse:collapse;width:100%}td,th{padding:7px;border:1px solid #cad3df;text-align:left}th{background:#eef3fa}.scroll{overflow:auto}p{max-width:1100px}</style><h1>Local processing in Go and in the browser</h1><p>${escape(report.scope)}</p><p>Status: ${escape(report.status)}. ${escape(report.environment.cpu)}; ${escape(report.environment.chrome)}. Warm-up ${options.warmMs} ms; sample ${options.sampleMs} ms × ${options.repeats}.</p>${report.notes.map(note=>`<p>${escape(note)}</p>`).join('')}<h2>Go and Chrome latency</h2><div class="scroll"><table><tr><th>Fixture</th><th>KiB</th><th>Stage</th><th>Go µs/op</th><th>Chrome µs/op</th><th>Chrome/Go latency</th></tr>${pairs}</table></div><h2>All measurements</h2><div class="scroll"><table><tr><th>Client</th><th>Fixture</th><th>KiB</th><th>Stage</th><th>Median µs/op</th><th>Min–max µs/op</th><th>Mbps</th><th>Go B/op</th><th>Error</th></tr>${rows}</table></div><p>The accompanying JSON contains full samples, configuration, versions, and source hashes.</p>`
}
async function save(){await mkdir(dirname(output),{recursive:true});await writeFile(output+'.json',JSON.stringify(report,null,2)+'\n');await writeFile(output+'.html',html()+'\n')}
let browser,goChild
try{
 await save()
 if(options.runtime!=='browser'){
  console.log('Go: compilation and testing.B, with race detection, coverage, and networking disabled')
  const binary=join(temp,'client-bench')
  await exec('go',['test','-c','-o',binary,'./channel/seagull/internal/diagnostics'],{cwd:root,env:{...process.env,GOWORK:'off'}})
  const child=spawn(binary,['-test.run=^TestIsolatedClientStages$','-test.bench=^BenchmarkClientStages$','-test.benchmem',`-test.benchtime=${options.sampleMs}ms`,`-test.count=${options.repeats}`],{cwd:root,env:{...process.env,SEAGULL_BENCH_SIZES:options.sizes.map(n=>n*1024).join(','),SEAGULL_BENCH_WARM_MS:String(options.warmMs),SEAGULL_BENCH_DICTIONARY:options.dictionary},stdio:['ignore','pipe','pipe']})
  goChild=child
  const exited=new Promise(resolve=>{child.once('error',error=>resolve({error}));child.once('exit',code=>resolve({code}))})
  const lines=createInterface({input:child.stdout});let stderr=''
  child.stderr.on('data',data=>{stderr+=String(data)})
  for await(const line of lines){
   const match=/^BenchmarkClientStages\/(random|repeated|records)\/(\d+)KiB\/([A-Za-z]+)(?:-\d+)?\s+(\d+)\s+(.+)$/.exec(line)
   if(!match)continue
   const [,kind,kib,stage,iterations,metrics]=match
   const values={};const parts=metrics.trim().split(/\s+/);for(let i=0;i<parts.length-1;i+=2)values[parts[i+1]]=Number(parts[i])
   const ns=values['ns/op'],workBytes=values['work-B']
   if(!Number.isFinite(ns)||!Number.isFinite(workBytes))throw new Error('Incomplete Go metrics: '+line)
   let row=report.rows.find(r=>r.client==='go'&&r.kind===kind&&r.size===Number(kib)*1024&&r.stage===stage)
   if(!row){row={client:'go',kind,size:Number(kib)*1024,stage,workBytes,samples:[]};report.rows.push(row)}
   row.samples.push({iterations:Number(iterations),ns,allocBytes:values['B/op'],allocs:values['allocs/op']})
   row.medianNs=median(row.samples.map(s=>s.ns));row.minNs=Math.min(...row.samples.map(s=>s.ns));row.maxNs=Math.max(...row.samples.map(s=>s.ns));row.mbps=workBytes*8000/row.medianNs;row.allocBytes=median(row.samples.map(s=>s.allocBytes));row.allocs=median(row.samples.map(s=>s.allocs))
   console.log(`Go ${kind} ${kib}KiB ${stage}: ${(ns/1000).toFixed(2)} µs/op (${row.samples.length}/${options.repeats})`)
   await save()
  }
  const completion=await exited
  if(completion.error||completion.code!==0)throw new Error('Go benchmark failed: '+(completion.error??completion.code)+' '+stderr)
  if(stderr)report.goStderr=stderr
  const expected=options.sizes.length*3*11
  if(report.rows.length!==expected||report.rows.some(row=>row.samples.length!==options.repeats))throw new Error('Incomplete Go benchmark matrix')
 }
 if(options.runtime!=='go'){
  console.log('Chrome: offline file:// bundle with HTTP and WebSocket blocked')
  await build({configFile:false,root:pkg,logLevel:'error',define:{'import.meta.url':JSON.stringify(pathToFileURL(join(temp,'isolated.js')).href)},build:{outDir:temp,emptyOutDir:false,minify:false,lib:{entry:join(pkg,'diagnostics/isolated-client.ts'),name:'SeagullIsolated',formats:['iife'],fileName:()=> 'isolated.js'}}})
  await writeFile(join(temp,'index.html'),'<!doctype html><meta charset="utf-8"><title>Seagull offline benchmark</title><meta http-equiv="Content-Security-Policy" content="connect-src data:"><script src="isolated.js"></script>')
  browser=await chromium.launch({executablePath:process.env.SEAGULL_CHROME??'/usr/bin/google-chrome',headless:true,args:['--no-sandbox','--disable-background-networking','--disable-background-timer-throttling']})
  const context=await browser.newContext({serviceWorkers:'block'})
  const blocked=[];await context.route(/^https?:\/\//,route=>{blocked.push(route.request().url());return route.abort()})
  const page=await context.newPage();page.setDefaultTimeout(120000)
  page.on('pageerror',error=>console.error('Chrome:',error.message))
  await page.goto(pathToFileURL(join(temp,'index.html')).href)
  await page.waitForFunction(()=>Boolean(globalThis.SeagullIsolated))
  report.environment.chrome=await browser.version();report.environment.userAgent=await page.evaluate(()=>navigator.userAgent)
  const wasm=await readFile(new URL('../node_modules/@bokuweb/zstd-wasm/dist/web/zstd.wasm',import.meta.url))
  const base={wasmURL:'data:application/wasm;base64,'+wasm.toString('base64'),...(dictionary?{dictionary:[...dictionary]}:{})}
  const stages=await page.evaluate(()=>globalThis.SeagullIsolated.stages)
  for(const kind of ['random','repeated','records'])for(const kib of options.sizes)for(const stage of stages){
   const config={...base,kind,size:kib*1024,stage}
   try{
    const row=await page.evaluate(({config,options})=>globalThis.SeagullIsolated.runCase(config,options),{config,options:{warmMs:options.warmMs,sampleMs:options.sampleMs,repeats:options.repeats}})
    report.rows.push({client:'browser',...row,allocBytes:null,allocs:null})
    console.log(`Chrome ${kind} ${kib}KiB ${stage}: ${(row.medianNs/1000).toFixed(2)} µs/op`)
   }catch(error){report.rows.push({client:'browser',kind,size:kib*1024,stage,error:String(error)});console.error(error)}
   await save()
  }
  report.blockedNetworkRequests=blocked
  if(blocked.length)throw new Error('The benchmark attempted to access the network')
 }
 report.status=report.rows.some(row=>row.error)?'failed':'complete'
 if(report.status==='failed')process.exitCode=1
}catch(error){report.status='failed';report.error=String(error);console.error(error);process.exitCode=1}
finally{if(goChild&&goChild.exitCode===null)goChild.kill('SIGTERM');await browser?.close();report.finishedAt=new Date().toISOString();await save();await rm(temp,{recursive:true,force:true})}
console.log(`Report: ${output}.html; status: ${report.status}`)
