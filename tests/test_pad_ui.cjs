// node --test tests/test_pad_ui.cjs. The interaction test also uses jsdom.
"use strict";
const assert=require("node:assert/strict");
const test=require("node:test");
const fs=require("node:fs");
const path=require("node:path");
const {align,features,landmark,side}=require("../spotlite/lab/static/pad-registration.js");

function scene(dx=0,dy=0,cleared=false){
 let seed=19;
 const out=new Uint8Array(side*side);
 for(let y=0;y<side;y++)for(let x=0;x<side;x++){
  seed=(Math.imul(seed,1664525)+1013904223)>>>0;
  const pad=cleared&&x>44&&x<120&&y>54&&y<116;
  const level=pad?215:45+(seed>>>25);
  if(x+dx>=0&&x+dx<side&&y+dy>=0&&y+dy<side)
   out[(y+dy)*side+x+dx]=level;
 }
 return out;
}

test("the northern landmark holds the scene through clearing and exposure changes",()=>{
 const ref=features(scene());
 const image=features(scene(2,-1,true)),offset=landmark(ref,image);
 const moved=features(scene(-6,5,true).map(v=>v*.8+20));
 for(const template of [null,{image,offset}]){
  const result=align(ref,moved,template);
  assert.ok(Math.abs(result.dx*side-6)<.2);
  assert.ok(Math.abs(result.dy*side+5)<.2);
 }
});

test("rejects low texture, repeated patterns and matches on the search boundary",()=>{
 const ref=features(scene()),flat=features(new Uint8Array(side*side));
 const repeated=features(scene().map((_,i)=>i%8<4?100:200));
 assert.equal(align(ref,flat),null);
 assert.equal(align(flat,ref),null);
 assert.equal(align(repeated,repeated),null);
 assert.equal(align(ref,features(scene(16,0))),null);
});

let JSDOM;
try{({JSDOM}=require("jsdom"));}catch(error){if(error.code!=="MODULE_NOT_FOUND")throw error;}

test("playback retains both views through zoom, pan, late images, skipped dates and pause",
 {skip:!JSDOM&&"Install jsdom to run the DOM interaction test"},async t=>{
 const load=name=>fs.readFileSync(path.join(__dirname,"../spotlite/lab/static",name),"utf8");
 const w=new JSDOM(load("index.html"),{url:"http://localhost/",runScripts:"outside-only"}).window;
 t.after(()=>w.close());
 const $=s=>w.document.querySelector(s),all=s=>[...w.document.querySelectorAll(s)];
 const frames=[0,1,2,3,4].map(i=>({asset:"p"+i,source:"NewSat",complete:i!==2,time:"2026-01-0"+(i+1)}));
 const assets=frames.map(f=>({id:f.asset,label:f.asset,group:"pad",width:side,height:side}));
 w.fetch=async()=>({ok:true,json:async()=>({assets,pad:{frames,segments:[],clearing:{lastPre:0,confirmed:1}}})});
 const textures=[scene(),scene(3,2),scene(),new Uint8Array(side*side),scene(-4,5)];
 let tick,release;
 w.setTimeout=fn=>{tick=fn;return 1;};
 w.HTMLImageElement.prototype.decode=async()=>{};
 w.HTMLCanvasElement.prototype.getContext=()=>({
  drawImage(img){this.gray=textures[Number(img.src.match(/assets\/p(\d)/)[1])];},
  getImageData(){return {data:Uint8Array.from({length:side*side*4},(_,i)=>this.gray[i>>2])};}
 });
 w.eval(all("script").map(s=>load(path.basename(s.src))).join("\n"));
 const settle=()=>new Promise(resolve=>setImmediate(resolve));
 await settle();
 const views=()=>all(".pad-viewport").map(v=>v.style.transform);
 const current=()=>$(".viewer:last-child .pad-viewport img");
 assert.equal(current().alt,"p1");
 assert.ok(current().style.transform.includes("%"));
 const stage=$(".image-stage");
 stage.setPointerCapture=()=>{};
 $('[data-zoom="in"]').click();
 $('[data-action="pad-play"]').click();
 stage.dispatchEvent(new w.WheelEvent("wheel",{deltaY:-1}));
 stage.dispatchEvent(new w.MouseEvent("pointerdown",{clientX:40,clientY:40}));
 stage.dispatchEvent(new w.MouseEvent("pointermove",{clientX:56,clientY:32}));
 const zoomed=views();
 assert.equal(zoomed[0],zoomed[1]);
 assert.match(zoomed[0],/translate\(16px,\s*-8px\) scale\(1\.49/);
 await tick();
 assert.equal(current().alt,"p4"); // incomplete and low-texture dates skipped
 assert.equal($(".image-stage"),stage);
 assert.deepEqual(views(),zoomed);
 await tick(); // loop back to start
 assert.equal(current().alt,"p0");
 w.HTMLImageElement.prototype.decode=()=>new Promise(resolve=>release=resolve);
 const pending=tick();
 $('[data-action="pad-play"]').click();
 release();await pending;
 assert.equal(current().alt,"p0");
 w.HTMLImageElement.prototype.decode=async()=>{};
 $('[data-frame="2"]').click();await settle();
 assert.equal(current().alt,"p2");
 assert.match($("#pad-compare-content").textContent,/Unaligned/);
 $("#pad-align").click();await settle();
 assert.equal(current().style.transform,"");
 $('[data-action="pad-focus"]').click();await settle(); // full rerender
 assert.deepEqual(views(),zoomed);
 $('[data-zoom="reset"]').click();
 assert.deepEqual(views().map(v=>v.replaceAll(", ",",").replace("translate(0px)","translate(0px,0px)")),Array(2).fill("translate(0px,0px) scale(1)"));
});
