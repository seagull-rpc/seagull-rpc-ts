import {describe,expect,it} from 'vitest'
import {createFixture,summarize,validateOptions} from '../diagnostics/isolated-client.js'

describe('isolated client benchmarks',()=>{
 it('uses equivalent deterministic fixtures for all stages',()=>{
  for(const kind of ['random','repeated','records'] as const){
   const first=createFixture(kind,4096),second=createFixture(kind,4096)
   expect(first).toEqual(second)
   expect(first.data).toHaveLength(4096)
   if(kind==='records')expect((first.args as {Rows:unknown[]}).Rows).toHaveLength(32)
  }
  expect(Array.from(createFixture('random',4096).data.slice(0,8))).toEqual([165,163,196,152,136,77,29,41])
 })
 it('keeps samples and computes the median and spread while preserving missing metrics as null',()=>{
  const samples=[{iterations:10,elapsedMs:10},{iterations:10,elapsedMs:20},{iterations:10,elapsedMs:5}]
  expect(summarize(samples,1000)).toMatchObject({medianNs:1000000,minNs:500000,maxNs:2000000,mbps:8})
  expect(samples[0]!.elapsedMs).toBe(10)
  expect(()=>summarize([],1)).toThrow()
  expect(()=>summarize([{iterations:0,elapsedMs:1}],1)).toThrow()
 })
 it('rejects invalid or unbounded configurations',()=>{
  expect(()=>validateOptions({warmMs:0,sampleMs:50,repeats:1})).not.toThrow()
  for(const sampleMs of [0,NaN,Infinity,60001])expect(()=>validateOptions({warmMs:0,sampleMs,repeats:1})).toThrow()
  expect(()=>validateOptions({warmMs:-1,sampleMs:50,repeats:1})).toThrow()
  expect(()=>validateOptions({warmMs:0,sampleMs:50,repeats:1.5})).toThrow()
 })
})
