"use strict";
const $=s=>document.querySelector(s);
const esc=v=>String(v??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
const num=(v,n=2)=>typeof v==="number"&&Number.isFinite(v)?v.toFixed(n):"—";
const date=v=>v?String(v).slice(0,10):"—";
const stamp=v=>v?String(v).replace("T"," ").replace(/\.\d+Z?$/,"").replace(/\+00:00$/," UTC").replace(/Z$/," UTC"):"—";
const phaseColors={"Pre-pad":"#586776","Construction":"#d68f55","Pad built":"#d5b86d","Drilling":"#b37ccd","Completion / frac":"#d87587","Operations":"#68bda0","Reclamation":"#87a978","Uncertain":"#69767a"};
const tabNames={pad:"Well-pad timeline",archive:"Archive explorer",sr:"Super-resolution",registration:"Register & change",mosaic:"L1B mosaic",l1c:"L1C mosaic",animation:"Animate time series",tools:"Imagery tools"};
const S={tab:"pad",state:{assets:[]},assets:new Map(),jobs:new Map(),results:{},exampleTimes:{},active:{},pad:{current:0,ref:0,selected:new Set(),source:"all",filter:"all",reviewMode:"saved",screens:new Map(),align:true,playing:null,initialized:false},
 archive:{rows:[],selected:new Set(),outcome:"",collection:"quickview-visual",cached:true,chipWindow:"",chipSide:1024},
 sr:{source:"sr-chip",method:"swinir",scale:2,mode:"fast",download:false,region:null},
 reg:{scenario:"translation",reference:"reg-reference",moving:"reg-moving",method:"translation",maxShift:24,threshold:30,minPixels:32},
 mosaic:{mode:"mosaic",scenario:"multi-date",method:"first",ids:new Set(),composite:new Set(),minObs:2,screen:false,initialized:false},
 animation:{scenario:"pad",ids:[],reference:"",method:"auto",roi:[0,0,1,1],maxShift:32,seconds:.65,size:512,tones:false,mode:"comparison",initialized:false,start:new Date(Date.now()-365*86400000).toISOString().slice(0,10),end:new Date().toISOString().slice(0,10),maxFrames:10,gsd:.8,cloud:5},
 tools:{source:"sr-chip",action:"quality",second:"reg-reference"},renderId:0};
let toastTimer;
const offline=window.SPOTLITE_OFFLINE||null;
const offlineJobs=new Map();
function toast(message,error=false){const el=$("#toast");el.textContent=message;el.hidden=false;el.className="toast"+(error?" error":"");clearTimeout(toastTimer);toastTimer=setTimeout(()=>el.hidden=true,5000);}
async function api(path,options={}){
 if(offline){
  if(path==="/api/state")return offline.state;
  if(path.startsWith("/api/jobs/")&&offlineJobs.has(path.slice(10)))return offlineJobs.get(path.slice(10));
  if(path==="/api/jobs"&&options.method==="POST"){
   const request=JSON.parse(options.body),canonical=o=>JSON.stringify(Object.entries(o).sort(([a],[b])=>a.localeCompare(b)));
   const example=Object.values(offline.state.examples).find(e=>e.preset.kind===request.kind&&
    JSON.stringify(e.preset.inputs)===JSON.stringify(request.inputs)&&canonical(e.preset.options)===canonical(request.options));
   if(example){const id="offline-"+offlineJobs.size,job={id,kind:request.kind,status:"complete",cached:true,
     result:example.result,progress:"Recorded local result (offline preview)",elapsed_seconds:example.elapsed_seconds};
    offlineJobs.set(id,job);return job;}
  }
  throw new Error("Read-only offline preview. Open Launch Spotlite Lab.command to process new inputs.");
 }
 const response=await fetch(path,options);
 if(!response.ok){let message="Local request failed ("+response.status+").";try{const d=await response.json();message=d.error||d.detail||message}catch{}throw new Error(typeof message==="string"?message:"Check the request parameters.");}
 return response.json();
}
function post(path,data){return api(path,{method:"POST",headers:{"Content-Type":"application/json","X-Spotlite-Lab":"1"},body:JSON.stringify(data)});}
const asset=id=>S.assets.get(id);
const preview=(id,size=768)=>offline?(offline.previews[id]||""):"/api/assets/"+encodeURIComponent(id)+"/preview?size="+size;
const download=id=>"/api/assets/"+encodeURIComponent(id)+"/download";
const fileLabel=id=>asset(id)?.label||id;
const getResult=key=>S.results[key]?.data;
function useExample(key,kind,inputs,options={}){
 delete S.results[key];delete S.exampleTimes[key];delete S.active[key];
 const canonical=o=>JSON.stringify(Object.entries(o).sort(([a],[b])=>a.localeCompare(b)));
 const example=Object.values(S.state.examples||{}).find(e=>e.preset.kind===kind&&
  JSON.stringify(e.preset.inputs)===JSON.stringify(inputs)&&canonical(e.preset.options)===canonical(options));
 if(example){S.results[key]=example.result;S.exampleTimes[key]=example.elapsed_seconds;}
}
const srParams=()=>({method:S.sr.method,scale:S.sr.scale,mode:S.sr.mode,download_weights:S.sr.download,...S.sr.region?{region:S.sr.region}:{}});
const regParams=()=>({method:S.reg.method,max_shift:S.reg.maxShift,threshold:S.reg.threshold,min_pixels:S.reg.minPixels});
function refreshSRExample(){useExample("sr","sr",[S.sr.source],srParams());}
function refreshRegExample(){useExample("registration","registration",[S.reg.reference,S.reg.moving],regParams());}
function refreshMosaicExample(){const m=S.mosaic;useExample("mosaic","mosaic",[...m.ids],{method:m.method});}
function refreshCompositeExample(){const m=S.mosaic;useExample("composite","composite",[...m.composite],{min_observations:m.minObs,screen_clouds:m.screen});}
function previewTag(key){return S.exampleTimes[key]!=null?"<span class='help'>Precomputed local example · run to repeat</span>":"";}

function action(label,name,cls="secondary",extra=""){return `<button class="${cls}" data-action="${esc(name)}" ${extra}>${esc(label)}</button>`;}
function dl(id,label="Download TIFF"){if(offline)return "";return id?`<a class="download-link small" href="${download(id)}" download>${esc(label)} ↓</a>`:"";}
function field(label,control,help=""){return `<div class="field"><label>${esc(label)}</label>${control}${help?`<small>${esc(help)}</small>`:""}</div>`;}
function select(id,options,value){return `<select id="${id}">${options.map(([v,l])=>`<option value="${esc(v)}" ${String(v)===String(value)?"selected":""}>${esc(l)}</option>`).join("")}</select>`;}
function input(id,value,type="number",attributes=""){return `<input id="${id}" type="${type}" value="${esc(value)}" ${attributes}>`;}
function check(id,label,checked=false){return `<label class="check-line"><input type="checkbox" id="${id}" ${checked?"checked":""}><span>${esc(label)}</span></label>`;}
function assetSelector(id,selected,filter=()=>true){
 const list=[...S.assets.values()].filter(a=>(a.kind||"raster")==="raster"&&filter(a));
 const groups={};for(const a of list)(groups[a.group||"local"]??=[]).push(a);
 const order=["sr","registration","mosaic","archive","import","result","pad","local"];
 return `<select id="${id}">${order.filter(g=>groups[g]).map(g=>`<optgroup label="${esc({sr:"SR demo",registration:"Registration demo",mosaic:"Mosaic source windows",archive:"Archive",import:"Imported files",result:"Results",pad:"Pad time series",local:"Local"}[g]||g)}">${groups[g].map(a=>`<option value="${esc(a.id)}" ${a.id===selected?"selected":""}>${esc(a.label)}</option>`).join("")}</optgroup>`).join("")}</select>`;
}
function metric(label,value,detail="",good=false){return `<div class="metric ${good?"good":""}"><label>${esc(label)}</label><strong>${esc(value)}</strong>${detail?`<small>${esc(detail)}</small>`:""}</div>`;}
function head(title,subtitle,tag=""){return `<div class="page-head"><div><h1>${esc(title)}</h1><p>${esc(subtitle)}</p></div>${tag?`<span class="page-tag">${esc(tag)}</span>`:""}</div>`;}
function panel(title,body,tools="",foot=""){return `<section class="panel"><div class="panel-head"><h2>${esc(title)}</h2>${tools}</div><div class="panel-body">${body}</div>${foot?`<div class="panel-foot">${esc(foot)}</div>`:""}</section>`;}
function fact(label,value){return `<div class="fact"><span>${esc(label)}</span><b>${esc(value)}</b></div>`;}
function phaseChip(phase){return `<span class="phase-chip" style="background:${phaseColors[phase]||phaseColors.Uncertain}33;color:${phaseColors[phase]||phaseColors.Uncertain}">${esc(phase||"Uncertain")}</span>`;}
function viewHeader(id,label){
 const a=asset(id);return `<strong>${esc(label)}</strong><span>${a?esc(a.width+" × "+a.height):""}</span>`;
}
function viewFooter(id){
 const a=asset(id);return `<span>${a?esc(a.product_gsd?num(a.product_gsd,3)+" m product":a.pixel_size?num(a.pixel_size[0],3)+" grid units/px":""):""}</span>${id?dl(id):""}`;
}
function view(id,label,{small=false,tall=false,pad=false,placeholder="Run the processor to generate a result"}={}){
 const content=pad?'<div class="pad-viewport"></div><span class="marker-cross"></span>':
  id?`<img src="${preview(id,1024)}" alt="${esc(asset(id)?.label||label)}" draggable="false">`:`<div class="placeholder"><span>◇</span>${esc(placeholder)}</div>`;
 return `<div class="viewer"><div class="viewer-head">${viewHeader(id,label)}</div><div class="image-stage ${small?"small-stage":""} ${tall?"tall-stage":""}">${content}</div><div class="viewer-foot">${viewFooter(id)}</div></div>`;
}
function compare(id,a,b,la,lb,opts={}){return `<div data-comparison="${id}" class="compare">${view(a,la,opts)}${view(b,lb,opts)}</div>`;}
function zoomControls(id){return `<div class="zoom-controls" data-zoom-toolbar="${id}"><button class="ghost small" data-zoom="out" title="Zoom out">−</button><span data-zoom-level>100%</span><button class="ghost small" data-zoom="in" title="Zoom in">+</button><button class="ghost small" data-zoom="reset" title="Fit both images">Fit</button></div>`;}
function bindComparisons(scope=document){
 for(const el of scope.querySelectorAll("[data-comparison]:not([data-bound])")){
  el.dataset.bound="1";let drag=null;
  const isPad=el.dataset.comparison==="pad-compare";
  const targets=el.querySelectorAll(isPad?".pad-viewport":".image-stage img");
  let {scale=1,x=0,y=0}=(isPad && S.pad.viewport)||{};
  const toolbar=document.querySelector('[data-zoom-toolbar="'+el.dataset.comparison+'"]');
  const update=()=>{
   if(isPad)S.pad.viewport={scale,x,y};
   for(const target of targets)target.style.transform=`translate(${x}px,${y}px) scale(${scale})`;
   if(toolbar)toolbar.querySelector("[data-zoom-level]").textContent=Math.round(scale*100)+"%";
  };
  const set=n=>{scale=Math.max(1,Math.min(8,n));if(scale===1)x=y=0;update()};
  for(const stage of el.querySelectorAll(".image-stage")){
   stage.addEventListener("wheel",e=>{if(!stage.querySelector("img"))return;e.preventDefault();set(scale*(e.deltaY>0?.87:1.15));},{passive:false});
   stage.addEventListener("pointerdown",e=>{if(!stage.querySelector("img"))return;drag={px:e.clientX,py:e.clientY,x,y};stage.setPointerCapture(e.pointerId);});
   stage.addEventListener("pointermove",e=>{if(drag&&scale>1){x=drag.x+e.clientX-drag.px;y=drag.y+e.clientY-drag.py;update();}});
   stage.addEventListener("pointerup",()=>drag=null);stage.addEventListener("pointercancel",()=>drag=null);
  }
  if(toolbar)toolbar.onclick=e=>{const k=e.target.closest("[data-zoom]")?.dataset.zoom;if(k==="reset"){x=y=0;set(1)}else if(k==="in")set(scale*1.3);else if(k==="out")set(scale/1.3);};
  update();
 }
}
function swipe(a,b,labels=["Reference","Aligned"]){return a&&b?`<div class="viewer swipe-box"><div class="swipe-stage"><img src="${preview(b,1024)}" alt="${esc(labels[1])}"><img class="overlay" src="${preview(a,1024)}" alt="${esc(labels[0])}"><div class="swipe-line"></div><div class="swipe-labels"><span>${esc(labels[0])}</span><span>${esc(labels[1])}</span></div></div><div class="swipe-control"><label class="help">Drag the divider to compare alignment</label><input class="swipe-range" type="range" min="0" max="100" value="50"></div></div>`:"";}
function bindSwipe(){for(const el of document.querySelectorAll(".swipe-box")){const input=el.querySelector(".swipe-range");input.oninput=()=>{el.querySelector(".overlay").style.clipPath=`inset(0 ${100-Number(input.value)}% 0 0)`;el.querySelector(".swipe-line").style.left=input.value+"%";};}}
function assetLinks(key){const result=S.results[key];return result?.assets?.length?`<div class="result-summary">${result.assets.map(a=>`<div class="result-asset"><b>${esc(a.label)}</b>${dl(a.id,a.kind==="geojson"?"GeoJSON":a.kind==="image"?"Image":"TIFF")}</div>`).join("")}</div>`:"";}
function banner(key){const j=S.active[key]&&S.jobs.get(S.active[key]);if(!j)return "";const running=["queued","running"].includes(j.status);return `<div class="job-banner ${j.status==="failed"?"error":""}" data-banner="${esc(key)}">${running?'<span class="spinner"></span>':j.status==="complete"?'<span class="status-dot"></span>':""}<span>${esc(j.error||j.progress||j.status)}${j.elapsed_seconds!=null?" · "+num(j.elapsed_seconds,2)+" s":""}</span></div>`;}
function updateBanners(){for(const e of document.querySelectorAll("[data-banner]")){const key=e.dataset.banner;const markup=banner(key);if(markup)e.outerHTML=markup;}}
function renderJobs(){const jobs=[...S.jobs.values()].reverse();const running=jobs.filter(j=>["queued","running"].includes(j.status)).length;$("#job-count").textContent=running?running+" active":jobs.length?"Jobs · "+jobs.length:"Jobs";$("#job-indicator").className="status-dot"+(running?" warn":"");$("#job-list").innerHTML=jobs.length?jobs.map(j=>`<div class="job-row"><div class="job-title"><span>${esc(j.kind.replaceAll("_"," "))}</span><span class="${j.status==="failed"?"badge-cloud":"badge-clear"}">${esc(j.status)}</span></div><p>${esc(j.error||j.progress||"")}${j.elapsed_seconds!=null?" · "+num(j.elapsed_seconds)+" s":""}</p></div>`).join(""):'<p class="help" style="padding:16px">No jobs started in this session.</p>';}
async function refreshState(){const d=await api("/api/state");S.state=d;S.assets=new Map(d.assets.map(a=>[a.id,a]));const c=d.capabilities||{};$("#device-status").textContent="Compute: "+(c.device||"unknown").toUpperCase();$("#device-status").className="status-pill "+(c.device==="mps"||c.device==="cuda"?"online":"");$("#archive-status").textContent=c.archive_configured?"Archive: configured":"Archive: offline demos";$("#archive-status").className="status-pill "+(c.archive_configured?"online":"offline");$("#sidebar-status").innerHTML=`<span class="status-dot"></span> ${d.assets.length} local assets`;
 if(!S.pad.initialized&&d.pad?.frames?.length){S.pad.initialized=true;S.pad.current=d.pad.clearing?.confirmed??0;S.pad.ref=d.pad.clearing?.lastPre??0;S.pad.selected=new Set(d.pad.frames.filter(f=>f.complete).map(f=>f.asset));const initial=d.examples?.["cloud-series"];if(initial)for(const q of initial.result.data.rows||[])S.pad.screens.set(q.asset,q);refreshSRExample();refreshRegExample();if(d.demos?.pad_change)useExample("pad-change","temporal_change",d.demos.pad_change,padChangeParams());useExample("tools","quality",[S.tools.source],{max_band_shift:5});}
 if(!S.mosaic.initialized&&d.demos){S.mosaic.initialized=true;if(d.demos.synthetic)S.mosaic.scenario="controlled";S.mosaic.ids=new Set(d.demos.mosaic_temporal||d.demos.mosaic||[]);S.mosaic.composite=new Set(d.demos.composite||[]);refreshMosaicExample();refreshCompositeExample();}
 if(!S.animation.initialized){S.animation.initialized=true;const cached=harborIds();setAnimationPreset(cached.length>=3?"harbor":"pad",false);}
 if(S.archive.cached)loadCachedRows(false);
 if(offline){$("#archive-status").textContent="Read-only preview";$("#device-status").textContent="Recorded results";$("#import-button").disabled=true;$("#sidebar-status").innerHTML="<span class='status-dot'></span> Private offline preview";}
}
async function startJob(key,kind,inputs,options={}){
 try{
  const j=await post("/api/jobs",{kind,inputs,options});
  S.jobs.set(j.id,j);S.active[key]=j.id;renderJobs();render();
  while(true){
   await new Promise(r=>setTimeout(r,380));
   const current=await api("/api/jobs/"+j.id);S.jobs.set(j.id,current);renderJobs();updateBanners();
   if(current.status==="complete"){
    if(S.active[key]!==j.id){await refreshState();break;}
    S.results[key]=current.result;delete S.exampleTimes[key];
    if(key==="pad-review")S.pad.reviewMode="fresh";
    if(key==="pad-screen")for(const q of current.result.data.rows||[])S.pad.screens.set(q.asset,q);
    if(key==="archive-find"){S.archive.cached=false;S.archive.rows=(current.result.data.items||[]).map((row)=>({...row,key:row.id}));S.archive.selected.clear();}
    await refreshState();
    if(key==="harbor-fetch"){setAnimationPreset("harbor",false,current.result.data.inputs);render();if(S.animation.ids.length>=3)startJob("animation","registered_animation",animationInputs(),animationParams());break;}
    render();toast(offline?"Recorded local result shown.":current.cached?"Verified cached result reused.":"Processing complete.");break;
   }
   if(current.status==="failed"){render();toast(current.error||"Processing failed.",true);break;}
  }
 }catch(e){toast(e.message,true);}
}
function loadCachedRows(reset=true){
 const cached=[...S.assets.values()].filter(a=>a.group==="archive"&&a.id.startsWith("archive-")&&a.outcome===([ ...S.assets.values()].find(item=>item.group==="archive")?.outcome));
 S.archive.rows=cached.map(a=>({key:a.id,id:a.item_id,outcome_id:a.outcome,collection:a.source==="Synthetic"?"synthetic-demo":"quickview-visual",datetime:a.capture,gsd:a.product_gsd,
    bbox:a.bounds,asset:a.id,label:a.label,grid:a.item_id?.match(/37N_(\d+_\d+)/)?.[1]||"cached tile"}));
 S.archive.cached=true;if(!S.archive.outcome)S.archive.outcome=cached[0]?.source==="Synthetic"?"":cached[0]?.outcome||"";if(reset)S.archive.selected=new Set(cached.map(a=>a.id));
}
function resultDisplay(key){const r=S.results[key];if(!r)return "";return `<div class="stack">${r.assets.filter(a=>a.kind==="image").map(a=>`<div class="viewer"><div class="viewer-head"><strong>${esc(a.label)}</strong>${dl(a.id,"Download")}</div><img class="result-image" src="${preview(a.id)}" alt="${esc(a.label)}"></div>`).join("")}${assetLinks(key)}</div>`;}
function setTab(tab){if(!(tab in tabNames))return;if(S.pad.playing)padPlayback(false);S.tab=tab;$("#breadcrumb").textContent=tabNames[tab];for(const b of document.querySelectorAll("[data-tab]"))b.classList.toggle("active",b.dataset.tab===tab);render();window.scrollTo({top:0});}
function render(){S.renderId++;const v=$("#workspace");if(!S.state.assets){v.innerHTML='<div class="loading">Loading workspace…</div>';return;}
 if(S.tab==="pad")renderPad();else if(S.tab==="archive")renderArchive();else if(S.tab==="sr")renderSR();else if(S.tab==="registration")renderRegistration();else if(S.tab==="mosaic")renderMosaic();else if(S.tab==="l1c")renderL1C();else if(S.tab==="animation")renderAnimation();else renderTools();
 bindComparisons();bindSwipe();
}
const padChangeParams=()=>({roi:[.25,.25,.75,.75],threshold:15,max_shift:24,min_pixels:16});
function padFrame(i){
 const f=S.state.pad?.frames?.[i];if(!f||S.pad.reviewMode!=="fresh")return f;
 const r=getResult("pad-review")?.observations?.find(r=>r.frame_id===f.asset);
 return {...f,phase:r?.phase||"Uncertain",confidence:r?.confidence||"low",evidence:r?.evidence||"Not included in the fresh review."};
}
function reviewSegments(){
 const p=S.state.pad;if(S.pad.reviewMode!=="fresh")return p.segments;
 const report=getResult("pad-review"),find=n=>p.frames.findIndex(f=>f.asset===report?.observations?.find(o=>o.frame===n)?.frame_id);
 return (report?.segments||[]).map(r=>({...r,first:find(r.first_frame),last:find(r.last_frame),start:r.first_observed,end:r.last_observed})).filter(r=>r.first>=0&&r.last>=0);
}
function changeScanPanel(){
 const scan=getResult("pad-change"),rows=scan?.rows||[],measured=rows.filter(r=>r.status==="measured");
 const rowMarkup=rows.map(r=>{const i=S.state.pad.frames.findIndex(f=>f.asset===r.asset);
 return `<button class="scan-row" data-jump="${i}" title="${esc(r.reason||"Select observation for visual inspection")}"><span class="scan-date">${date(r.capture)}</span><span class="scan-bars">${r.status==="measured"?`<i class="scan-roi" style="width:${100*r.change_fraction}%"></i><i class="scan-background" style="width:${100*r.background_fraction}%"></i>`:""}</span><b>${r.status==="measured"?num(r.change_fraction*100,0)+"%":"—"}</b></button>`;}).join("");
 return panel("Local change screening",`<p class="panel-subtitle">Register each clear same-source image to a fixed reference, normalize brightness against its surroundings, and flag coherent changes inside the central 50% square. No external model or image upload.</p>
 <div class="controls">${action("Scan clearing example","pad-change-demo","primary")}${action("Scan selected","pad-change-selected","secondary")}</div>${banner("pad-change")}${previewTag("pad-change")}
 ${scan?`<div class="fact-list">${fact("Reference",date(asset(scan.reference)?.capture))}${fact("Measured",measured.length+" / "+rows.length)}${fact("Uncertain",rows.length-measured.length)}</div><div class="legend"><span><i style="background:#d99657"></i>ROI changed</span><span><i style="background:#799b9d"></i>Background changed</span></div><div class="scan-list">${rowMarkup}</div><p class="help">Click a date to inspect the image. Missing scores represent deliberate abstentions, not no change. This is not a phase classifier.</p>`:""}
 `);}
function saveJSON(data,filename){
 const url=URL.createObjectURL(new Blob([JSON.stringify(data,null,2)],{type:"application/json"}));const a=document.createElement("a");a.href=url;a.download=filename;a.click();setTimeout(()=>URL.revokeObjectURL(url),2000);
}

function visibleFrames(){return (S.state.pad?.frames||[]).map((f,i)=>({...padFrame(i),index:i})).filter(f=>{
 const sensor=S.pad.source==="all"||f.source===S.pad.source;
 const qa=S.pad.screens.get(f.asset)?.status||f.quality;
 const quality=S.pad.filter==="all"||S.pad.filter==="selected"&&S.pad.selected.has(f.asset)||S.pad.filter==="clear"&&(qa==="clear"||qa==="reviewed-clear")||S.pad.filter==="limited"&&(!f.complete||qa==="cloud"||qa==="unknown");
 return sensor&&quality;
});}
function padDateFraction(time){const frames=S.state.pad.frames;return 100*(Date.parse(time)-Date.parse(frames[0].time))/Math.max(1,Date.parse(frames.at(-1).time)-Date.parse(frames[0].time));}
function renderPad(){
 const p=S.state.pad;
 if(!p?.frames?.length){$("#workspace").innerHTML=head("Well-pad timeline","Stage the reviewed local PadPulse demonstration.")+'<div class="empty">Run the demo staging command described in README.md.</div>';return;}
 const count=p.frames.length,ns=p.frames.filter(f=>f.source==="NewSat").length;
 const activeSegments=reviewSegments();
 const segmentMarkup=activeSegments.map(seg=>{const l=padDateFraction(p.frames[seg.first].time),r=padDateFraction(p.frames[seg.last].time);return `<button class="timeline-segment" data-jump="${seg.first}" title="${esc(seg.phase+" · "+date(seg.start)+" – "+date(seg.end))}" style="left:${l}%;width:${Math.max(.25,r-l)}%;background:${phaseColors[seg.phase]||phaseColors.Uncertain}" aria-label="${esc(seg.phase)}"></button>`;}).join("");
 const legend=[...new Set(activeSegments.map(s=>s.phase))].map(phase=>`<span><i style="background:${phaseColors[phase]||phaseColors.Uncertain}"></i>${esc(phase)}</span>`).join("");
 const event=p.clearing||{};
 const jump=[["lastPre","Last clear pre-pad"],["first","First visible clearing"],["confirmed","Confirmed footprint"]].filter(([k])=>event[k]!=null).map(([k,l])=>`<button class="event-item" data-jump="${event[k]}"><span>${esc(l)}</span><b>${date(padFrame(event[k])?.time)}</b></button>`).join("");
 $("#workspace").innerHTML=head("Well-pad timeline","Site "+p.site+" · "+p.region+" · "+Math.round(p.ground_extent_m)+" m common ground area",S.pad.reviewMode==="fresh"?"Fresh vision review":p.site==="synthetic"?"Synthetic demonstration":"Saved PadPulse review")+
 `<div class="metrics">${metric("Observations",count,p.site==="synthetic"?"Fictional exercises":ns+" NewSat · "+(count-ns)+" other")}${metric("Complete source chips",p.complete_frames,(count-p.complete_frames)+" limited views retained visually")}${metric("Reviewed phase segments",activeSegments.length,S.pad.reviewMode==="fresh"?"New vision hypotheses":p.site==="synthetic"?"Synthetic labels":"Imported review evidence")}${metric("First visible clearing",event.first!=null?date(padFrame(event.first).time):"—",p.site==="synthetic"?"Fixture date, not a field event":"Observed date, not start of work",true)}</div>
 <div class="layout-main">
   <div class="stack">
    <section class="panel"><div class="panel-head"><h2>Compare observations</h2><div class="controls"><label class="check-line" title="Align to a fixed reference, skipping ambiguous frames during playback"><input type="checkbox" id="pad-align" ${S.pad.align?"checked":""}>Align images</label>${zoomControls("pad-compare")}</div></div><div class="panel-body">
     <div id="pad-compare-content">${compare("pad-compare",null,null,"Reference","Selected",{pad:true})}</div>
     <div class="timeline-wrap">
       <div class="controls" style="justify-content:space-between"><div class="controls">${action("‹","pad-prev","ghost small")}${action(S.pad.playing?"Pause":"▶ Play","pad-play","secondary small")}${action("›","pad-next","ghost small")}</div><span id="pad-position" class="help"></span>${action("Set as reference","pad-reference","ghost small")}</div><div class="controls" style="margin:8px 0">${action("Compare in registration","pad-register","secondary small")}${getResult("pad-review")?select("pad-review-mode",[["saved","Saved PadPulse review"],["fresh","Fresh review only"]],S.pad.reviewMode):""}${action("Export timeline JSON","pad-export","ghost small")}</div>
       <input id="pad-slider" type="range" min="0" max="${count-1}" value="${S.pad.current}" aria-label="Select observation">
       <div class="timeline-track">${segmentMarkup}<div id="pad-marker" class="timeline-marker"></div></div>
       <div class="timeline-axis"><span>${date(p.frames[0].time)}</span><span>${date(p.frames[Math.floor(count/2)].time)}</span><span>${date(p.frames.at(-1).time)}</span></div>
       <div class="legend">${legend}</div>
     </div>
    </div></section>
    <section class="panel"><div class="panel-head"><h2>Contact sheet</h2><span class="help" id="selection-count"></span></div><div class="panel-body">
      <div class="contact-head"><div class="controls">${select("pad-source",[["all","All sensors"],...[...new Set(p.frames.map(f=>f.source))].map(source=>[source,source])],S.pad.source)} ${select("pad-filter",[["all","All observations"],["selected","Selected only"],["clear","Clear / reviewed"],["limited","Cloud / limited"]],S.pad.filter)}</div>
      <div class="controls">${action("Select visible","pad-select-visible","ghost small")}${action("Clear selection","pad-clear","ghost small")}${action("Focus around date","pad-focus","secondary small")}</div></div>
      <div class="contact-grid" id="pad-grid"></div>
      <div class="controls" style="margin-top:13px">${action("Contact sheet","pad-sheet","secondary")}${action("Animate / stabilize","pad-animation","secondary")}${action("Screen clouds","pad-screen","secondary")}${action("Exclude screened clouds","pad-exclude-clouds","ghost")}</div>
      ${banner("pad-sheet")}${banner("pad-animation")}${banner("pad-screen")}${resultDisplay("pad-sheet")}${resultDisplay("pad-animation")}
    </div></section>
   </div>
   <div class="stack">
     <section class="panel"><div class="panel-head"><h2>Observation evidence</h2></div><div class="panel-body" id="pad-evidence"></div></section>
     ${changeScanPanel()}
     ${panel("Clearing milestone",`<div class="help">Saved evidence from the reviewed series. Dates are first observed, not exact operational transitions.</div><div class="event-list">${jump}</div>${event.description?`<p class="evidence">${esc(event.description)}</p>`:""}`)}
     ${panel("Run a fresh phase review",`<p class="panel-subtitle">Use selected, co-located complete chips and local cloud screening. Choose up to 60 observations. The existing Luna review remains unchanged.</p>${check("pad-external","I authorize sending selected imagery to the configured OpenAI vision model.",false)}${action("Review selected frames","pad-review","primary button-full")}${banner("pad-review")}${getResult("pad-review")?`<p class="notice">New vision review: ${getResult("pad-review").observations?.length||0} observations, ${getResult("pad-review").segments?.length||0} segments.</p><div class="qa-rows">${(getResult("pad-review").observations||[]).slice(0,15).map(r=>`<div class="qa-row"><span>${date(r.captured_at||r.time)}<br>${esc(r.phase)}</span><strong>${esc(r.confidence)}</strong></div>`).join("")}</div>`:""}`)}
   </div>
 </div>`;
 updatePadFocus();renderPadGrid();
 $("#pad-align").onchange=e=>{S.pad.align=e.target.checked;updatePadFocus();};
 $("#pad-slider").oninput=e=>{S.pad.current=Number(e.target.value);updatePadFocus();highlightFrames();};
 $("#pad-source").onchange=e=>{S.pad.source=e.target.value;renderPadGrid();};
 $("#pad-filter").onchange=e=>{S.pad.filter=e.target.value;renderPadGrid();};
 if($("#pad-review-mode"))$("#pad-review-mode").onchange=e=>{S.pad.reviewMode=e.target.value;render();};
}
// Frame selection, comparison reference and image registration are independent.
// Keep the anchor fixed even when the user changes the left-hand observation.
async function padImage(id){
 const img=new Image();
 img.src=preview(id,1024);
 await img.decode();
 img.draggable=false;
 img.alt=fileLabel(id);
 return img;
}

function padMatcher(pad){
 const anchor=pad.frames[pad.clearing?.lastPre??0];
 const post=pad.frames.find(f=>f.complete&&f.source==="NewSat"&&f.phase==="Operations");
 const first=pad.frames[pad.clearing?.first]?.time;
 const offsets=new Map();
 let base,secondary;
 return async (frame,img)=>{
  if(!frame.complete)return null;
  if(offsets.has(frame.asset))return offsets.get(frame.asset);
  const read=f=>f.asset===frame.asset?Promise.resolve(img):padImage(f.asset);
  try{
   base??=read(anchor).then(PadRegistration.sample);
   const ref=await base;
   if(frame.asset===anchor.asset)return {dx:0,dy:0};
   let template=null;
   if(post&&first&&frame.time>=first){
    secondary??=read(post).then(source=>{
     const image=PadRegistration.sample(source),offset=PadRegistration.landmark(ref,image);
     return offset?{image,offset}:null;
    }).catch(()=>null);
    template=await secondary;
   }
   const offset=PadRegistration.align(ref,PadRegistration.sample(img),template);
   offsets.set(frame.asset,offset);
   return offset;
  }catch(error){
   base=null;
   throw error;
  }
 };
}

async function preparePadFrame(frame,align){
 const img=await padImage(frame.asset);
 let offset=null;
 if(align){
  S.pad.match??=padMatcher(S.state.pad);
  // Keep manual inspection available even when the anchor cannot be read.
  try{offset=await S.pad.match(frame,img);}
  catch{return {img,offset:null,unavailable:true};}
  if(offset)img.style.transform=`translate(${offset.dx*100}%,${offset.dy*100}%)`;
 }
 return {img,offset};
}

// Keep both stages mounted. Commit the image, its correction and its labels
// together, ignoring late responses to earlier slider/keyboard movements.
async function showPadFrame(viewer,frame,label,prepared){
 const align=S.pad.align,id=frame.asset;
 if(viewer.requested?.id===id&&viewer.requested.align===align)return;
 const request=viewer.requested={id,align};
 viewer.setAttribute("aria-busy","true");
 let result;
 try{result=prepared||await preparePadFrame(frame,align);}catch{result=null;}
 if(!viewer.isConnected||viewer.requested!==request)return;
 viewer.setAttribute("aria-busy","false");
 const viewport=viewer.querySelector(".pad-viewport");
 if(result){
  viewport.replaceChildren(result.img);
 }else{
  viewport.replaceChildren();
  delete viewer.requested;
 }
 viewer.querySelector(".viewer-head").innerHTML=viewHeader(id,label+" · "+date(frame.time));
 const status=!result?"Preview unavailable":result.unavailable?"Alignment unavailable":
  align&&!result.offset?"Unaligned · skipped in Play":"";
 viewer.querySelector(".viewer-foot").innerHTML=status?`<span class="badge-cloud">${status}</span>${dl(id)}`:viewFooter(id);
}

function padPlayback(on){
 const pad=S.pad;
 clearTimeout(pad.playing);
 pad.playing=on?setTimeout(advancePad,720):null;
 const button=$('[data-action="pad-play"]');
 if(button)button.textContent=on?"Pause":"▶ Play";
}

async function advancePad(){
 const pad=S.pad,{playing,current,align}=pad,n=S.state.pad.frames.length;
 const stale=()=>pad.playing!==playing||pad.current!==current||pad.align!==align;
 try{
  if($('#pad-compare-content .viewer[aria-busy="true"]'))return;
  for(let step=1;step<n;step++){
   const index=(current+step)%n,frame=padFrame(index);
   if(align&&!frame.complete)continue;
   const result=await preparePadFrame(frame,align);
   if(stale())return;
   if(result.unavailable){
    padPlayback(false);
    toast("Alignment is unavailable. Turn off Align images to play the originals.",true);
    return;
   }
   if(align&&!result.offset)continue;
   pad.current=index;
   updatePadFocus(result);
   highlightFrames();
   return;
  }
  padPlayback(false);
  toast("No other aligned dates. Turn off alignment to play all observations.");
 }catch(error){
  if(!stale()){
   padPlayback(false);
   toast("Could not load the next observation. Try Play again.",true);
  }
 }finally{
  if(pad.playing===playing)pad.playing=setTimeout(advancePad,720);
 }
}
function updatePadFocus(prepared){
 if(!$("#pad-compare-content"))return;
 const f=padFrame(S.pad.current),r=padFrame(S.pad.ref);if(!f||!r)return;
 const [reference,selected]=document.querySelectorAll("#pad-compare-content .viewer");
 showPadFrame(reference,r,"Reference");
 showPadFrame(selected,f,"Selected",prepared);
 $("#pad-slider").value=S.pad.current;$("#pad-position").textContent=`${S.pad.current+1} / ${S.state.pad.frames.length} · ${date(f.time)}`;
 $("#pad-marker").style.left=padDateFraction(f.time)+"%";
 const q=S.pad.screens.get(f.asset),gs=f.native_gsd||f.product_gsd;
 $("#pad-evidence").innerHTML=`<div class="controls" style="justify-content:space-between">${phaseChip(f.phase)}<span class="help">${esc(f.confidence)} confidence</span></div><div class="fact-list">${fact("Acquisition UTC",stamp(f.time))}${fact("Sensor",f.source)}${fact("Native / product GSD",gs?num(gs,2)+" m":"Unknown")}${fact("Rendered spacing",num(f.spacing,2)+" m/px")}${fact("Source",f.complete?(f.source==="Synthetic"?"Complete generated chip":"Complete archive chip"):"Incomplete display-only")}${fact("Quality",q?q.status:f.quality)}</div>
 <p class="evidence">${esc(f.evidence)}</p>${q?`<div class="notice">Local re-screen: ${esc(q.status)} · cloud ${num(q.cloud,1)}% · valid ${num(q.valid,1)}%</div>`:""}<div class="controls">${dl(f.asset)}${action(S.pad.selected.has(f.asset)?"Exclude frame":"Include frame","pad-toggle-current","ghost small",f.complete?"":"disabled")}</div>`;
}
function renderPadGrid(){
 const el=$("#pad-grid");if(!el)return;const rows=visibleFrames();
 el.innerHTML=rows.length?rows.map(f=>{const selected=S.pad.selected.has(f.asset),q=S.pad.screens.get(f.asset)?.status||f.quality;
 return `<div class="frame-card ${f.index===S.pad.current?"active":""} ${selected?"":"excluded"}" data-frame="${f.index}" tabindex="0" aria-label="${esc("Frame "+(f.index+1)+" "+date(f.time))}">
 <img loading="lazy" src="${preview(f.asset,160)}" alt="${esc(date(f.time)+" "+f.source)}"><label class="frame-select" title="Include in selected observations"><input type="checkbox" data-select-frame="${esc(f.asset)}" ${selected?"checked":""} ${f.complete?"":"disabled"} aria-label="Include frame ${f.index+1}"></label><span class="frame-num">${f.index+1}</span><div class="frame-info"><b>${date(f.time)}</b><small>${esc(f.source)} · ${num(f.spacing,2)} m</small><small class="badge-${q==="cloud"?"cloud":q==="clear"||q==="reviewed-clear"?"clear":"unknown"}">${esc(q)}</small><small>${esc(f.phase)}</small></div><div class="frame-phase" style="background:${phaseColors[f.phase]||phaseColors.Uncertain}"></div></div>`;}).join(""):'<div class="empty">No observations match these filters.</div>';
 updateSelectionCount();
}
function updateSelectionCount(){if($("#selection-count"))$("#selection-count").textContent=S.pad.selected.size+" selected · "+visibleFrames().length+" visible";}
function highlightFrames(){for(const el of document.querySelectorAll("[data-frame]"))el.classList.toggle("active",Number(el.dataset.frame)===S.pad.current);}
function jumpPad(index){const n=S.state.pad?.frames?.length||0;if(!n)return;S.pad.current=Math.max(0,Math.min(n-1,index));updatePadFocus();highlightFrames();}
function togglePad(id){const f=S.state.pad.frames.find(f=>f.asset===id);if(!f?.complete)return;if(S.pad.selected.has(id))S.pad.selected.delete(id);else S.pad.selected.add(id);renderPadGrid();updatePadFocus();}
function selectedPad(){return S.state.pad.frames.filter(f=>S.pad.selected.has(f.asset)&&f.complete).map(f=>f.asset);}
function drawFootprints(canvas,rows,selected,{onToggle,key="key",imagery=true}={}){
 if(!canvas)return;
 const usable=rows.filter(r=>Array.isArray(r.bbox)&&r.bbox.length===4&&r.bbox.every(Number.isFinite));
 const dpr=Math.min(2,window.devicePixelRatio||1);const box=canvas.getBoundingClientRect();canvas.width=Math.max(1,Math.round(box.width*dpr));canvas.height=Math.max(1,Math.round(box.height*dpr));
 const ctx=canvas.getContext("2d");ctx.scale(dpr,dpr);const W=box.width,H=box.height;const images=new Map(),rects=[];
 if(!usable.length){ctx.fillStyle="#789391";ctx.font="12px sans-serif";ctx.textAlign="center";ctx.fillText("No footprints to display",W/2,H/2);return;}
 let west=Math.min(...usable.map(r=>r.bbox[0])),south=Math.min(...usable.map(r=>r.bbox[1])),east=Math.max(...usable.map(r=>r.bbox[2])),north=Math.max(...usable.map(r=>r.bbox[3]));
 let dx=Math.max(east-west,1e-6),dy=Math.max(north-south,1e-6);const m=32;
 const scale=Math.min((W-2*m)/dx,(H-2*m)/dy),x0=(W-dx*scale)/2,y0=(H-dy*scale)/2;
 const project=(x,y)=>[x0+(x-west)*scale,y0+(north-y)*scale];
 const render=()=>{
  ctx.clearRect(0,0,W,H);ctx.fillStyle="#0e1c1e";ctx.fillRect(0,0,W,H);ctx.strokeStyle="#263c3d";ctx.lineWidth=1;
  for(let x=0;x<W;x+=40){ctx.beginPath();ctx.moveTo(x,0);ctx.lineTo(x,H);ctx.stroke()}
  for(let y=0;y<H;y+=40){ctx.beginPath();ctx.moveTo(0,y);ctx.lineTo(W,y);ctx.stroke()}
  rects.length=0;
  for(let i=0;i<usable.length;i++){const row=usable[i],b=row.bbox,[x,y]=project(b[0],b[3]),[right,bottom]=project(b[2],b[1]);
    const w=right-x,h=bottom-y,chosen=selected.has(row[key]),im=images.get(row[key]);
    if(im?.complete&&im.naturalWidth){ctx.globalAlpha=chosen?.96:.55;ctx.drawImage(im,x,y,w,h);ctx.globalAlpha=1;}
    else {ctx.fillStyle=chosen?"#78cda724":"#56757628";ctx.fillRect(x,y,w,h);}
    ctx.strokeStyle=chosen?"#a7efd0":"#6c8d8e";ctx.lineWidth=chosen?2:1.2;
    const geometry=row.geometry;
    if(!im&&geometry?.coordinates){
     const polygons=geometry.type==="Polygon"?[geometry.coordinates]:geometry.type==="MultiPolygon"?geometry.coordinates:[];
     for(const polygon of polygons){for(const ring of polygon){ctx.beginPath();ring.forEach((p,j)=>{const [px,py]=project(p[0],p[1]);j?ctx.lineTo(px,py):ctx.moveTo(px,py)});ctx.closePath();ctx.stroke();}}
    }else ctx.strokeRect(x,y,w,h);
    rects.push({x,y,w,h,row});
    if(w>25&&h>18){const label=row.mapLabel||String(i+1);ctx.font="bold 11px sans-serif";const tw=ctx.measureText(label).width+10;ctx.fillStyle=chosen?"#133b30":"#17292b";ctx.fillRect(x+3,y+3,tw,18);ctx.fillStyle=chosen?"#baf2d7":"#afc4c0";ctx.fillText(label,x+8,y+16);}
  }
  ctx.fillStyle="#9fbcba";ctx.font="11px sans-serif";ctx.textAlign="center";ctx.fillText("N",W-20,18);ctx.beginPath();ctx.moveTo(W-20,23);ctx.lineTo(W-25,36);ctx.lineTo(W-15,36);ctx.closePath();ctx.fill();
  ctx.textAlign="left";ctx.fillStyle="#88a09e";ctx.fillText(usable.length+" footprints",12,19);
 };
 if(imagery)for(const r of usable){if(r.asset){const im=new Image();im.onload=render;im.src=preview(r.asset,512);images.set(r[key],im);}}
 render();
 canvas.onclick=e=>{const p=canvas.getBoundingClientRect(),x=e.clientX-p.left,y=e.clientY-p.top;const hit=[...rects].reverse().find(r=>x>=r.x&&x<=r.x+r.w&&y>=r.y&&y<=r.y+r.h);if(hit&&onToggle)onToggle(hit.row[key]);};
}
function archiveSelection(key){if(S.archive.selected.has(key))S.archive.selected.delete(key);else S.archive.selected.add(key);renderArchive();}
function renderArchive(){
 const a=S.archive,rows=a.rows,selected=rows.filter(r=>a.selected.has(r.key)),count=selected.length;
 $("#workspace").innerHTML=head("Archive explorer","Discover product footprints, select exact tiles, and retrieve only what you need.",a.cached?"Cached archive outcome":"Satellogic archive")+
 `<div class="layout-main wide-aside">
 <div class="stack">
 ${panel("Imagery footprints",`<div class="canvas-wrap"><canvas class="map-canvas" id="archive-canvas"></canvas><span class="map-key">Click a footprint to select · ${count} selected</span></div>${a.cached?`<p class="panel-subtitle" style="margin-top:10px">Cached product footprints (synthetic when labeled as such). Imagery is shown over its projected tile extent; transparent regions are missing source coverage.</p>`:""}`,`<div class="controls">${action("Select all","archive-select-all","ghost small")}${action("Deselect","archive-deselect","ghost small")}</div>`)}
 ${panel("Product inventory",rows.length?`<div class="table-wrap"><table class="table"><thead><tr><th></th><th>Capture UTC</th><th>Product</th><th>GSD</th><th>Cloud</th><th>Outcome / tile</th></tr></thead><tbody>${rows.map(r=>`<tr class="${a.selected.has(r.key)?"selected-row":""}" data-archive-row="${esc(r.key)}"><td><input type="checkbox" data-archive-check="${esc(r.key)}" ${a.selected.has(r.key)?"checked":""}></td><td>${date(r.datetime)}</td><td>${esc(r.collection)}</td><td>${r.gsd!=null?num(r.gsd,3)+" m":"—"}</td><td>${r.cloud_cover!=null?num(r.cloud_cover,1)+"%":"—"}</td><td class="truncate" title="${esc(r.id)}">${esc(r.grid||r.id)}</td></tr>`).join("")}</tbody></table></div>`:'<div class="empty">Search or load the cached demonstration.</div>',`<span class="help">${rows.length} products · ${count} selected</span>`)}
 ${a.cached&&selected.length?panel("Selected source tiles",`<div class="three">${selected.slice(0,3).map(r=>`<div class="tile-card selected"><img src="${preview(r.asset,384)}" alt="${esc(r.label)}"><div class="tile-info"><b>${esc(r.grid)}</b><small>${num(r.gsd,2)} m · archive tile</small>${dl(r.asset)}<button class="ghost small" data-sr-source="${esc(r.asset)}">Enhance crop</button></div></div>`).join("")}</div>`):""}
 ${resultDisplay("archive-delivery")}${getResult("archive-chip")?panel("Remote range-read preview",view(getResult("archive-chip").output,"Selected COG window",{tall:true})+`<p class="help">${esc(JSON.stringify(getResult("archive-chip").transfer))}</p>`):""}
 </div>
 <div class="stack">
 ${panel("Find acquisition",field("Outcome ID",input("archive-outcome",a.outcome,"text"))+field("Collection",select("archive-collection",[["quickview-visual","Full resolution visual"],["quickview-visual-thumb","Thumbnail footprints"],["l1d-sr","Delivered L1D-SR"]],a.collection))+
 `<div class="controls">${action("Lookup outcome","archive-outcome","primary")}${action("Cached demo","archive-cached","secondary")}</div>${banner("archive-find")}`)}
 ${panel("Search by area",`<div class="split">${field("Start",input("search-start",a.start||"2026-01-01","date"))}${field("End",input("search-end",a.end||"2026-12-19","date"))}</div>${field("BBox · west, south, east, north",input("search-bbox",a.bbox||"","text"),"WGS84 decimal degrees; enter a permitted area.")}${field("Maximum cloud (%)",input("search-cloud",a.cloud??30,"number","min=0 max=100 step=1"))}${field("Maximum GSD (m; optional)",input("search-gsd",a.gsd??"","number","min=0.001 step=0.01"))}${field("Minimum sun elevation (°; optional)",input("search-sun",a.sun??"","number","min=-90 max=90"))}${action("Search archive","archive-search","primary button-full")}`)}
 ${panel("Retrieve selected products",`<div class="fact-list">${fact("Selected",count)}${fact("Contract","Environment default")}</div><p class="panel-subtitle">A bounded range read generates an overview or chip without giving GDAL a signed URL. Full deliveries verify exact outcome membership.</p>${!a.cached?field("Optional pixel window · x,y,w,h",input("archive-chip-window",a.chipWindow,"text"),"Leave blank to read a whole-tile overview.")+field("Maximum output side",input("archive-chip-side",a.chipSide,"number","min=64 max=2048")):""}${action("Read selected COG window","archive-chip","secondary button-full",count===1&&!a.cached?"":"disabled")}${action("Download selected tiles","archive-download","primary button-full",count>0&&count<=8&&!a.cached?"":"disabled")}${a.cached?'<div class="notice">These source tiles are already staged. Download individual TIFFs from their cards, or use them in Imagery tools.</div>':""}${banner("archive-chip")}${banner("archive-delivery")}`)}
 <div class="notice ${S.state.capabilities?.archive_configured?"":"warn"}">${S.state.capabilities?.archive_configured?"Credentials are configured. Live reads use the selected default contract.":"Live archive credentials are not configured. The offline demo remains available."}</div>
 </div></div>`;
 drawFootprints($("#archive-canvas"),rows,a.selected,{onToggle:archiveSelection});
 for(const [id,prop] of [["archive-outcome","outcome"],["archive-collection","collection"],["search-start","start"],["search-end","end"],["search-bbox","bbox"],["search-cloud","cloud"],["search-gsd","gsd"],["search-sun","sun"],["archive-chip-window","chipWindow"],["archive-chip-side","chipSide"]])$("#"+id)?.addEventListener("change",e=>a[prop]=e.target.value);
}
function selectedArchive(){return S.archive.rows.filter(r=>S.archive.selected.has(r.key));}
function archiveOptions(){
 const selected=selectedArchive(),outcomes=new Set(selected.map(r=>r.outcome_id));if(!selected.length||outcomes.size!==1)throw new Error("Select exact tile IDs from a single outcome.");
 const collections=new Set(selected.map(r=>r.collection));if(collections.size!==1)throw new Error("Select one product collection.");
 return {outcome:selected[0].outcome_id,collection:selected[0].collection,items:selected.map(r=>r.id)};
}
function centerRegion(a){const w=Math.min(512,a.width),h=Math.min(512,a.height);return [Math.floor((a.width-w)/2),Math.floor((a.height-h)/2),w,h];}
function openSRSource(id){
 const a=asset(id);if(!a)return;
 S.sr.source=id;S.sr.region=Math.max(a.width,a.height)>1024?centerRegion(a):null;
 refreshSRExample();setTab("sr");
}
function regionControls(a){
 if(!a)return "";
 const s=S.sr,r=s.region;
 return check("sr-region-on","Process a selected source window",!!r)+(r?`
 <div class="crop-picker" id="sr-crop-picker"><img src="${preview(a.id,768)}" alt="Source tile for crop selection" draggable="false"><div id="sr-crop-box" class="crop-box"></div></div>
 <p class="help">Drag on the source image or set exact source pixel coordinates.</p>
 <div class="split">${field("X",input("sr-x",r[0],"number","min=0"))}${field("Y",input("sr-y",r[1],"number","min=0"))}${field("Width",input("sr-w",r[2],"number","min=1"))}${field("Height",input("sr-h",r[3],"number","min=1"))}</div>
 ${action("Center 512 px","sr-center","ghost small")}`:"");
}
function bindRegion(a){
 if(!a)return;
 const s=S.sr,box=$("#sr-crop-picker"),indicator=$("#sr-crop-box");
 $("#sr-region-on").onchange=e=>{s.region=e.target.checked?centerRegion(a):null;refreshSRExample();render();};
 if(!box||!s.region)return;
 const pct=()=>{const [x,y,w,h]=s.region;Object.assign(indicator.style,{left:x/a.width*100+"%",top:y/a.height*100+"%",width:w/a.width*100+"%",height:h/a.height*100+"%"});};
 const constrain=r=>{const x=Math.max(0,Math.min(a.width-1,Math.round(r[0]))),y=Math.max(0,Math.min(a.height-1,Math.round(r[1])));
 return [x,y,Math.max(1,Math.min(a.width-x,Math.round(r[2]))),Math.max(1,Math.min(a.height-y,Math.round(r[3])))];};
 const coords=e=>{const b=box.getBoundingClientRect();return [Math.max(0,Math.min(a.width,(e.clientX-b.left)/b.width*a.width)),Math.max(0,Math.min(a.height,(e.clientY-b.top)/b.height*a.height))];};
 let first=null;
 box.onpointerdown=e=>{first=coords(e);box.setPointerCapture(e.pointerId);};
 box.onpointermove=e=>{if(!first)return;const second=coords(e);s.region=constrain([Math.min(first[0],second[0]),Math.min(first[1],second[1]),Math.abs(second[0]-first[0]),Math.abs(second[1]-first[1])]);pct();};
 box.onpointerup=()=>{if(first){first=null;refreshSRExample();render();}};
 box.onpointercancel=()=>{first=null;render();};
 const fields=["sr-x","sr-y","sr-w","sr-h"];for(const id of fields)$("#"+id).onchange=()=>{const values=fields.map(id=>Number($("#"+id).value));if(values.every(Number.isFinite)){s.region=constrain(values);refreshSRExample();render();}};
 pct();
}
function renderSR(){
 const s=S.sr,result=getResult("sr"),source=asset(s.source);
 $("#workspace").innerHTML=head("Super-resolution","Compare native imagery with local upsampling and learned enhancement.","Local model inference")+
 `<div class="layout-main"><div class="stack">
 ${panel("Before and after",compare("sr-compare",result?.original||s.source,result?.enhanced,"Original · source pixels",result?result.method+" · "+result.scale+"× output":"Enhanced result",{tall:false}),zoomControls("sr-compare"))}
 ${result?`<div class="metrics">${metric("Method",result.method)}${metric("Scale",result.scale+"×","Pixel sampling only")}${metric("Device",result.device||"CPU")}${metric("Elapsed",num(S.jobs.get(S.active.sr)?.compute_seconds??S.exampleTimes.sr??S.jobs.get(S.active.sr)?.elapsed_seconds,2)+" s","Processor execution",true)}</div>`:""}
 ${result?panel("Swipe comparison",swipe(result.original,result.enhanced,["Original","Enhanced"])+"<p class=\"help\">The inferred detail is a visual hypothesis, not a measured improvement in optical resolution.</p>"):""}
 ${assetLinks("sr")}
 </div><div class="stack">
 ${panel("Enhancement settings",field("Source raster",assetSelector("sr-source",s.source))+field("Processor",select("sr-method",[["swinir","SwinIR-S"],["realesrgan","Real-ESRGAN+"],["lanczos","Lanczos baseline"]],s.method))+
 field("Scale",select("sr-scale",[[2,"2×"],[4,"4×"]],s.scale))+field("Processing mode",select("sr-mode",[["fast","Fast"],["original","Original / reference"]],s.mode))+regionControls(source)+
 `<div class="fact-list">${fact("Input size",source?(s.region?s.region[2]+" × "+s.region[3]:source.width+" × "+source.height):"—")}${fact("Compute",S.state.capabilities?.device||"—")}${fact("Local model weights","Verified checkpoints")}</div>${check("sr-download","Allow downloading missing verified public model weights.",s.download)}${action("Enhance source","sr-run","primary button-full")}${banner("sr")}${previewTag("sr")}`)}
 ${panel("Processor notes",`<p class="panel-subtitle">${s.source==="sr-chip"?"The demonstration is a 512 × 512 source crop. See its provenance label.":"Select a local RGB GeoTIFF or a smaller source window."} The SDK preserves the selected georeferenced extent and validity mask.</p><hr class="divider"><div class="fact-list">${fact("Source product GSD",source?.product_gsd?num(source.product_gsd,3)+" m":"Not supplied")}${fact("2× output grid spacing",source?.pixel_size?num(source.pixel_size[0]/2,4)+" CRS units":"—")}${fact("4× output grid spacing",source?.pixel_size?num(source.pixel_size[0]/4,4)+" CRS units":"—")}</div><div class="notice warn">Learned models can invent plausible detail. Confirm findings using native or independently validated imagery.</div>`)}
 </div></div>`;
 for(const [id,prop,convert] of [["sr-source","source",String],["sr-method","method",String],["sr-scale","scale",Number],["sr-mode","mode",String]])$("#"+id).onchange=e=>{s[prop]=convert(e.target.value);if(prop==="source"){const a=asset(s.source);s.region=a&&Math.max(a.width,a.height)>1024?centerRegion(a):null;}refreshSRExample();render();};
 $("#sr-download").onchange=e=>{s.download=e.target.checked;refreshSRExample();render();};
 bindRegion(source);
}
function setScenario(scenario){
 S.reg.scenario=scenario;const d=S.state.demos?.registration;
 if(scenario==="translation"){S.reg.reference=d?.reference||"reg-reference";S.reg.moving=d?.moving||"reg-moving";S.reg.method="translation";}
 else if(scenario==="affine"){S.reg.reference=d?.reference||"reg-reference";S.reg.moving=d?.affine||"reg-affine";S.reg.method="affine";}
 else if(scenario==="temporal"&&d?.temporal){[S.reg.reference,S.reg.moving]=d.temporal;S.reg.method="translation";}
 refreshRegExample();render();
}
function drawTies(canvas,result){
 if(!canvas||!result?.report?.points?.length)return;
 const rect=canvas.getBoundingClientRect(),dpr=Math.min(2,devicePixelRatio||1);canvas.width=rect.width*dpr;canvas.height=rect.height*dpr;
 const ctx=canvas.getContext("2d");ctx.scale(dpr,dpr);const W=rect.width,H=rect.height,a=asset(result.reference);const im=new Image();
 im.onload=()=>{
  ctx.fillStyle="#0a1415";ctx.fillRect(0,0,W,H);const scale=Math.min(W/a.width,H/a.height),w=a.width*scale,h=a.height*scale,x0=(W-w)/2,y0=(H-h)/2;ctx.drawImage(im,x0,y0,w,h);
  for(const p of result.report.points){const x=x0+p.reference_x*scale,y=y0+p.reference_y*scale;ctx.strokeStyle=p.inlier?"#a6f3bf":"#f1a18b";ctx.fillStyle=ctx.strokeStyle;ctx.lineWidth=1.8;ctx.beginPath();ctx.arc(x,y,4,0,Math.PI*2);ctx.stroke();ctx.beginPath();ctx.moveTo(x0+p.moving_x*scale,y0+p.moving_y*scale);ctx.lineTo(x,y);ctx.stroke();ctx.beginPath();ctx.arc(x,y,1.5,0,Math.PI*2);ctx.fill();}
 };
 im.src=preview(result.reference,768);
}
function renderRegistration(){
 const s=S.reg,r=getResult("registration"),report=r?.report;
 const note=s.scenario==="translation"?"Same real image, with a known injected shift of +7.25 px right and −5.5 px up. Expected correction ≈ −7.25, +5.5 pixels.":
 s.scenario==="affine"?"Same real image with injected rotation, scale, shear and translation. Spatial tie points estimate an affine correction.":
 s.scenario==="temporal"?"Compare two dated exercises. Residual differences may reflect surface change, illumination and sensor effects; synthetic data are not observations.":
 "Select georeferenced reference and moving imagery covering the same ground.";
 const methodTitle=report?r.method==="affine"?"Robust affine":"Subpixel translation":"Alignment";
 $("#workspace").innerHTML=head("Register & change","Reproject imagery to a common grid, estimate residual alignment, then measure observed change.","Pixel-level alignment")+
 `<div class="layout-main wide-aside">
 <div class="stack">
 ${panel("Reference and moving image",compare("reg-input",r?.reference||s.reference,r?.moving_grid||s.moving,"Reference","Moving · before alignment"),zoomControls("reg-input"))}
 ${r?`<div class="metrics">${metric("Correction X",num(report.dx,2)+" px","Positive shifts right")}${metric("Correction Y",num(report.dy,2)+" px","Positive shifts down")}${metric("Correlation before",num(report.correlation_before,3),"High-pass image agreement")}${metric("Correlation after",num(report.correlation,3),methodTitle,true)}</div>
 ${panel("Co-registered comparison",swipe(r.reference,r.aligned,["Reference","Aligned moving"])+'<div class="controls" style="margin-top:10px">'+dl(r.aligned)+"</div>")}
 ${panel("Change before and after registration",compare("reg-diff",r.before,r.after,"Before alignment","After alignment",{small:true})+
 `<div class="split" style="margin-top:10px">${metric("Mean absolute error · before",num(r.mean_absolute_before,2),"Comparable cells: "+r.common_pixels)}${metric("Mean absolute error · after",num(r.mean_absolute_after,2),"Same comparable cells",true)}</div><div class="legend"><span><i style="background:#f35f3d"></i>Moving brighter</span><span><i style="background:#66a6f9"></i>Moving darker</span><span>Identical display range</span></div>`,zoomControls("reg-diff"))}
 ${report.points?.length?panel("Affine tie points",`<canvas id="tie-canvas" class="tie-canvas"></canvas><div class="legend"><span><i style="background:#a6f3bf"></i>Inlier</span><span><i style="background:#f1a18b"></i>Rejected tie</span></div><p class="help">${report.inliers} / ${report.ties} spatial ties · RMSE ${num(report.rmse_pixels,3)} px</p>`):""}
 ${panel("Residual change candidates",view(r.regions,"Thresholded regions",{small:true})+`<div class="fact-list">${fact("Threshold",r.threshold+" sample units")}${fact("Regions",r.change.regions)}${fact("Changed cells",r.change.changed_pixels)}${fact("Comparable area",num(r.change.fraction_changed*100,2)+"% above threshold")}</div>${dl(r.vectors,"Download change polygons")}<p class="help">Candidate differences are not confirmed land-use changes. Check cloud, shadows and spectral/radiometric differences.</p>`)}
 ${assetLinks("registration")}`:""}
 </div>
 <div class="stack">
 ${panel("Registration scenario",field("Demonstration",select("reg-scenario",[["translation","Controlled translation"],["affine","Controlled affine warp"],["temporal","Dated clearing exercise"],["custom","Custom local images"]],s.scenario))+`<div class="notice">${esc(note)}</div>`+
 field("Reference image",assetSelector("reg-reference",s.reference))+field("Moving image",assetSelector("reg-moving",s.moving))+field("Alignment method",select("reg-method",[["translation","Subpixel translation"],["affine","Robust affine (spatial ties)"]],s.method))+
 field("Maximum residual shift (px)",input("reg-max-shift",s.maxShift,"number","min=2 max=80"))+
 field("Change threshold (sample units)",input("reg-threshold",s.threshold,"number","min=1 max=255"))+
 field("Minimum vector component (pixels)",input("reg-min-pixels",s.minPixels,"number","min=4 max=10000"))+
 `${action("Align & detect change","registration-run","primary button-full")}${banner("registration")}${previewTag("registration")}`)}
 ${panel("What is measured?",`<div class="qa-rows"><div class="qa-row"><span>Stage 1</span><strong>Grid reprojection</strong></div><div class="qa-row"><span>Stage 2</span><strong>Phase correlation</strong></div><div class="qa-row"><span>Stage 3</span><strong>Quality gates</strong></div><div class="qa-row"><span>Stage 4</span><strong>Residual change</strong></div></div><p class="help">Affine supports small image-plane rotation, shear and scale. Neither method resolves terrain parallax or guarantees absolute geolocation.</p>`)}
 </div></div>`;
 $("#reg-scenario").onchange=e=>setScenario(e.target.value);
 for(const [id,prop] of [["reg-reference","reference"],["reg-moving","moving"],["reg-method","method"]])$("#"+id).onchange=e=>{s[prop]=e.target.value;if(prop!=="method")s.scenario="custom";refreshRegExample();render();};
 for(const [id,prop] of [["reg-max-shift","maxShift"],["reg-threshold","threshold"],["reg-min-pixels","minPixels"]])$("#"+id).onchange=e=>{s[prop]=Number(e.target.value);refreshRegExample();render();};
 drawTies($("#tie-canvas"),r);
}
function harborIds(){
 const rows=[...S.assets.values()].filter(a=>a.series==="long-beach-harbor"&&a.capture).sort((a,b)=>a.capture.localeCompare(b.capture));
 const dates=new Set();return rows.filter(a=>{const d=date(a.capture);if(dates.has(d))return false;dates.add(d);return true;}).map(a=>a.id).slice(0,60);
}
function seriesStamp(v){return v?String(v).slice(0,19).replace("T"," ")+" UTC":"—";}
function animationInputs(){return [...S.animation.ids].sort((a,b)=>(asset(a)?.capture||"9999").localeCompare(asset(b)?.capture||"9999"));}
function animationParams(){const a=S.animation;return {method:a.method,reference_index:Math.max(0,animationInputs().indexOf(a.reference)),roi:a.roi,max_shift:a.maxShift,seconds:a.seconds,size:a.size,match_tones:a.tones};}
function refreshAnimationExample(){useExample("animation","registered_animation",animationInputs(),animationParams());}
function setAnimationPreset(kind,redraw=true,ids=null){
 const a=S.animation;a.scenario=kind;a.ids=[...new Set(ids||(kind==="harbor"?harborIds():kind==="pad"?(S.state.demos?.animation||S.state.demos?.composite||[]):[]))];
 a.reference=animationInputs()[0]||"";a.method="auto";a.roi=[0,0,1,1];a.maxShift=32;a.seconds=.65;a.size=512;a.tones=false;a.mode="comparison";
 if(kind==="pad"&&S.state.demos?.animation_settings){const p=S.state.demos.animation_settings;a.reference=p.reference;a.roi=p.roi;}
 refreshAnimationExample();if(redraw)render();
}
function renderAnimation(){
 const a=S.animation,ids=animationInputs(),r=getResult("animation"),report=r?.report;
 const available=[...S.assets.values()].filter(x=>(x.kind||"raster")==="raster"&&x.bands>=3&&x.dtype==="uint8"&&!a.ids.includes(x.id));
 const cached=harborIds().length;
 const modes=[["comparison","Before / after"],["stabilized","Co-registered"],["original","Grid only"]];
 const img=r?.[a.mode];
 const rows=report?.rows||[];
 $("#workspace").innerHTML=head("Animate imagery time series","Fixed-view, dated animations with optional sub-pixel image registration.")+
 `<div class="layout-main"><div class="stack">
 ${panel("Time series animation",`<div class="tabs" style="margin-bottom:10px">${modes.map(([v,l])=>`<button data-action="animation-view-${v}" class="${a.mode===v?"active":""}">${esc(l)}</button>`).join("")}</div>${img?`<div class="animation-stage"><img id="series-animation" src="${preview(img)}" alt="${esc(fileLabel(img))}"></div><div class="controls" style="margin-top:10px">${action("Replay","animation-replay","secondary")}${dl(img,"Download GIF")}${previewTag("animation")}</div>`:`<div class="empty">${a.scenario==="harbor"&&!ids.length?"Retrieve genuine Long Beach Harbor imagery to create this example.":"Choose captures and generate the animation."}</div>`}${banner("animation")}`)}
 ${report?`<div class="metrics">${metric("Included captures",report.frame_count+" / "+report.requested)}${metric("Common coverage",num(report.common_coverage*100,1)+"%","Same mask on every frame",true)}${metric("Excluded",report.excluded,"Unreliable or incomplete")}${metric("Grid",report.grid_shape[1]+" × "+report.grid_shape[0])}</div>`:""}
 ${panel("Selected captures · "+ids.length,ids.length?`<div class="contact-grid animation-grid">${ids.map(id=>{const x=asset(id),row=rows.find(y=>y.asset===id);return `<div class="tile-card ${id===a.reference?"selected":""}"><img src="${preview(id,256)}" alt="${esc(fileLabel(id))}"><div class="tile-info"><b title="${esc(seriesStamp(x?.capture))}">${esc(x?.capture?date(x.capture):fileLabel(id))}</b>${x?.capture?`<small>${esc(String(x.capture).slice(11,19))} UTC</small>`:""}<small>${id===a.reference?"Reference · ":""}${esc(x?.product_gsd?num(x.product_gsd)+" m GSD":x?.source||"Local")}</small>${row?`<small>${esc(row.status==="excluded"?"Excluded":row.method||"Included")}</small>`:""}<button class="ghost small" data-animation-remove="${esc(id)}">Remove</button></div></div>`}).join("")}</div>`:'<p class="help">Add captured or imported RGB rasters below.</p>')}
 ${rows.length?panel("Registration quality",`<div class="table-scroll"><table class="data-table"><thead><tr><th>Date</th><th>Method / status</th><th>Shift x/y (px)</th><th>Correlation before → after</th></tr></thead><tbody>${rows.map(q=>`<tr><td>${esc(q.capture?seriesStamp(q.capture):q.label)}</td><td>${esc(q.status==="excluded"?q.reason:q.method)}</td><td>${q.dx!=null?num(q.dx,2)+" / "+num(q.dy,2):"—"}</td><td>${q.correlation!=null?num(q.correlation_before,3)+" → "+num(q.correlation,3):"—"}</td></tr>`).join("")}</tbody></table></div>`):""}
 </div><div class="stack">
 ${panel("Demonstration areas",`<div class="controls">${action("Long Beach Harbor"+(cached?" · "+cached:""),"animation-harbor",a.scenario==="harbor"?"primary":"secondary")}${action("PadPulse example","animation-pad",a.scenario==="pad"?"primary":"secondary")}</div><p class="help">Long Beach Harbor · Middle Harbor. Fetch genuine Quickview-visual COG windows covering the same ~1.2 km area, at distinct dates. Archive access is required on first retrieval.</p><div class="split">${field("Start",input("series-start",a.start,"date"))}${field("End",input("series-end",a.end,"date"))}</div><div class="split">${field("Max captures",input("series-count",a.maxFrames,"number","min=3 max=16"))}${field("Max GSD (m)",input("series-gsd",a.gsd,"number","min=.3 max=1.5 step=.05"))}</div>${field("Max catalogue cloud (%)",input("series-cloud",a.cloud,"number","min=0 max=20 step=1"))}${action("Fetch harbor & animate","animation-fetch","primary button-full",offline||!S.state.capabilities?.archive_configured?"disabled":"")}${!S.state.capabilities?.archive_configured?'<p class="help">Start with your explicit Satellogic credentials to enable harbor retrieval.</p>':""}${banner("harbor-fetch")}`)}
 ${panel("Stabilization settings",`${field("Reference capture",select("series-reference",ids.length?ids.map(id=>[id,asset(id)?.capture?seriesStamp(asset(id).capture)+" · "+(asset(id).source||"Local"):fileLabel(id)]):[["","No captures"]],a.reference))}${field("Alignment",select("series-method",[["auto","Auto · robust affine or translation"],["translation","Sub-pixel translation"],["affine","Robust affine"],["none","None · geographic grid only"]],a.method))}${a.reference?`<div class="field"><label>Stable ground · drag to select</label><div id="series-roi-picker" class="roi-picker"><img src="${preview(a.reference,384)}" alt="Reference capture for stable ground selection" draggable="false"><span id="series-roi-box" style="left:${a.roi[0]*100}%;top:${a.roi[1]*100}%;width:${(a.roi[2]-a.roi[0])*100}%;height:${(a.roi[3]-a.roi[1])*100}%"></span></div>${action("Use whole frame","animation-roi-reset","ghost small")}</div>`:""}${field("Stable region (left, top, right, bottom)",input("series-roi",a.roi.join(", "),"text"),"Normalized 0–1 bounds. Choose stationary land/structures; avoid ships, water and changing work sites.")}${field("Maximum shift (reference px)",input("series-shift",a.maxShift,"number","min=2 max=80"))}<div class="split">${field("Seconds per frame",input("series-seconds",a.seconds,"number","min=.2 max=5 step=.05"))}${field("Display size (px)",select("series-size",[[384,"384"],[512,"512"]],a.size))}</div>${check("series-tones","Reduce brightness flicker (display only)",a.tones)}${action("Generate animation","animation-run","primary button-full",ids.length<2?"disabled":"")}<p class="help">Every date is aligned to the same reference; ambiguous frames are excluded. Image-plane registration is not absolute geolocation.</p>`)}
 ${panel("Add your own imagery",`${assetSelector("series-add",available[0]?.id||"",x=>available.some(y=>y.id===x.id))}${action("Add selected raster","animation-add","secondary button-full",available.length?"":"disabled")}<p class="help">Use the same ground area and RGB visual products. Add GeoTIFFs using the sidebar import control.</p>`)}
 </div></div>`;
 for(const [id,prop] of [["series-start","start"],["series-end","end"]])$("#"+id).onchange=e=>a[prop]=e.target.value;
 for(const [id,prop] of [["series-count","maxFrames"],["series-gsd","gsd"],["series-cloud","cloud"]])$("#"+id).onchange=e=>a[prop]=Number(e.target.value);
 for(const [id,prop] of [["series-reference","reference"],["series-method","method"]])$("#"+id).onchange=e=>{a[prop]=e.target.value;refreshAnimationExample();render();};
 for(const [id,prop] of [["series-shift","maxShift"],["series-seconds","seconds"],["series-size","size"]])$("#"+id).onchange=e=>{a[prop]=Number(e.target.value);refreshAnimationExample();render();};
 $("#series-roi").onchange=e=>{const v=e.target.value.split(",").map(Number);if(v.length!==4||v.some(x=>!Number.isFinite(x)||x<0||x>1)||v[0]>=v[2]||v[1]>=v[3]){toast("Enter a valid normalized rectangle.",true);return;}a.roi=v;refreshAnimationExample();render();};
 $("#series-tones").onchange=e=>{a.tones=e.target.checked;refreshAnimationExample();render();};
 const picker=$("#series-roi-picker");if(picker){let origin=null;const point=e=>{const r=picker.getBoundingClientRect();return [Math.max(0,Math.min(1,(e.clientX-r.left)/r.width)),Math.max(0,Math.min(1,(e.clientY-r.top)/r.height))];};const rect=p=>[Math.min(origin[0],p[0]),Math.min(origin[1],p[1]),Math.max(origin[0],p[0]),Math.max(origin[1],p[1])];const draw=v=>{const q=$("#series-roi-box");q.style.left=v[0]*100+"%";q.style.top=v[1]*100+"%";q.style.width=(v[2]-v[0])*100+"%";q.style.height=(v[3]-v[1])*100+"%";};picker.onpointerdown=e=>{origin=point(e);picker.setPointerCapture(e.pointerId);};picker.onpointermove=e=>{if(origin)draw(rect(point(e)));};picker.onpointerup=e=>{if(!origin)return;const v=rect(point(e)).map(x=>Number(x.toFixed(3)));origin=null;if(v[2]-v[0]<.1||v[3]-v[1]<.1){draw(a.roi);toast("Select a larger stable region.",true);return;}a.roi=v;refreshAnimationExample();render();};picker.onpointercancel=()=>{origin=null;draw(a.roi);};}
}
function renderMosaic(){
 const m=S.mosaic,isComposite=m.mode==="composite",result=getResult(isComposite?"composite":"mosaic");
 const demo=(m.scenario==="multi-date"?S.state.demos?.mosaic_temporal||[]:S.state.demos?.mosaic||[]).map((id,i)=>({asset:id,key:id,bbox:asset(id)?.bounds,mapLabel:String.fromCharCode(65+i)}));
 const verified=demo.length===3&&demo.every(r=>asset(r.asset)?.collection==="quickview-visual"&&asset(r.asset)?.cloud_percent===0&&asset(r.asset)?.product_gsd>0&&asset(r.asset)?.product_gsd<=.8);
 const comp=[...(S.state.demos?.composite||[])];
 const optional=[...S.assets.values()].filter(a=>(a.group==="import"||a.group==="archive"||a.group==="result")&&(a.kind||"raster")==="raster");
 $("#workspace").innerHTML=head("L1B mosaic & composite","Combine ready-to-use tiles or observations on a matching grid.")+
 `<div class="tabs" style="margin-bottom:16px"><button data-action="mosaic-mode" class="${!isComposite?"active":""}">Spatial mosaic</button><button data-action="composite-mode" class="${isComposite?"active":""}">Temporal median</button><button data-action="open-l1c">L1C strip editor ↗</button></div>
 <div class="layout-main"><div class="stack">
 ${!isComposite?panel("Overlapping source windows",`<div class="canvas-wrap"><canvas id="mosaic-canvas" class="map-canvas"></canvas><span class="map-key">Select overlapping windows · ${m.ids.size} inputs</span></div><div class="three" style="margin-top:10px">${demo.map((r,i)=>`<div class="tile-card ${m.ids.has(r.asset)?"selected":""}"><img src="${preview(r.asset,384)}" alt="Window ${r.mapLabel}"><div class="tile-info"><label><input type="checkbox" data-mosaic-check="${r.asset}" ${m.ids.has(r.asset)?"checked":""}>Window ${r.mapLabel}</label><small>${asset(r.asset)?.width} × ${asset(r.asset)?.height} · ${esc(date(asset(r.asset)?.capture)||"")}</small>${asset(r.asset)?.collection==="quickview-visual"?`<small>Quickview-visual · ${num(asset(r.asset).product_gsd)} m GSD</small><small>Local cloud: ${num(asset(r.asset).cloud_percent,0)}% · Strip: ${num(asset(r.asset).outcome_cloud_percent,4)}%</small>`:""}${dl(r.asset)}</div></div>`).join("")}</div>`,`<span class="help">Projected footprint view</span>`):
 panel("Temporal source stack",`<div class="three">${comp.map(id=>`<div class="tile-card ${m.composite.has(id)?"selected":""}"><img src="${preview(id,384)}" alt="${esc(fileLabel(id))}"><div class="tile-info"><label><input type="checkbox" data-composite-check="${id}" ${m.composite.has(id)?"checked":""}>${date(asset(id)?.capture)}</label><small>${esc(asset(id)?.source||"NewSat")}</small></div></div>`).join("")}</div><p class="help">Selected pre-change dates on a common grid. The synthetic dataset is fictional.</p>`)}
 ${result?panel(isComposite?"Composite result":"Generated mosaic",isComposite?compare("composite-result",result.output,result.support,"Temporal median","Valid observation count",{tall:false}):compare("mosaic-result",result.output,result.support,"Mosaic image","Number of valid sources",{tall:false}),isComposite?zoomControls("composite-result"):zoomControls("mosaic-result")):panel("Output",'<div class="empty">Run the selected operation to generate a georeferenced output.</div>')}
 ${result&&isComposite?`<div class="metrics">${metric("Sources used",result.report.used)}${metric("Excluded",result.report.excluded)}${metric("Valid coverage",num(result.report.valid_fraction*100,1)+"%")}${metric("Median support",num(result.report.median_observations,1),"Per valid output cell",true)}</div>`:""}
 ${result&&!isComposite?`<div class="metrics">${metric("Source windows",result.tiles)}${metric("Coverage",num(result.coverage*100,1)+"%","Of output extent")}${metric("Overlap",num(result.overlap*100,1)+"%","Of valid cells")}${metric("Merge method",result.method==="feather"?"Feathered":"First valid")}</div>`:""}
 ${assetLinks(isComposite?"composite":"mosaic")}
 </div><div class="stack">
 ${isComposite?panel("Temporal composite settings",`<p class="panel-subtitle">Reproject selected images onto the first image's grid, ignore invalid pixels, and calculate the median. The observation-count raster reveals support.</p>${field("Minimum observations per cell",input("composite-min",m.minObs,"number","min=1 max=16"))}${check("composite-screen","Exclude entire frames flagged by the local RGB cloud heuristic.",m.screen)}
 <div class="fact-list">${fact("Selected inputs",m.composite.size)}${fact("Statistic","Temporal median")}</div>${action("Generate temporal median","composite-run","primary button-full")}${banner("composite")}${previewTag("composite")}`):
 panel("Mosaic settings",`${field("Demonstration",select("mosaic-scenario",[["multi-date","Multi-date source windows"],["controlled","Same source · controlled overlap"]],m.scenario))}<p class="panel-subtitle">${m.scenario==="multi-date"?(verified?`Three distinct dates: ${demo.map(r=>date(asset(r.asset)?.capture)).join(", ")}. Verified Quickview-visual COG-derived RGB chips; no cloud detected in the displayed windows. Common ${num(asset(demo[0].asset)?.ground_sampling_m,3)} m ground grid. Residual positional and tonal differences remain.`:"This runtime does not contain independently verified multi-date archive data; synthetic scenes are a controlled overlap exercise."):"Three overlapping windows cropped from one source image. This isolates mosaicking from temporal or radiometric differences."}</p>${field("Overlap treatment",select("mosaic-method",[["first","First valid pixel · preserve samples"],["feather","Distance-weighted feather · visual only"]],m.method))}<div class="fact-list">${fact("Selected windows",m.ids.size)}${verified?fact("Common ground sampling",num(asset(demo[0].asset)?.ground_sampling_m,3)+" m"):""}${fact("Missing pixels","Transparent mask")}</div>${action("Generate mosaic","mosaic-run","primary button-full")}${banner("mosaic")}${previewTag("mosaic")}<hr class="divider"><p class="help">Feathering blends observations for display; use original source imagery for quantitative analytics. The count raster exposes overlap and gaps.</p>`)}
 ${panel("Add other local rasters",`<p class="panel-subtitle">Select compatible local imports or delivered products. Spatial inputs must share a pixel grid; temporal inputs must cover the same ground and compatible bands.</p>${select("mosaic-add",optional.length?optional.map(a=>[a.id,a.label]):[["","No additional rasters"]],optional[0]?.id||"")}${action("Add to selected inputs","mosaic-add","secondary button-full",optional.length?"":"disabled")}<div class="result-summary">${[...isComposite?m.composite:m.ids].map(id=>`<div class="result-asset"><b>${esc(fileLabel(id))}</b><button class="ghost small" data-remove-mosaic="${esc(id)}">Remove</button></div>`).join("")}</div>`)}
 </div></div>`;
 if(!isComposite){drawFootprints($("#mosaic-canvas"),demo,m.ids,{onToggle:id=>toggleMosaic(id,false)});
 $("#mosaic-scenario").onchange=e=>{m.scenario=e.target.value;m.ids=new Set(m.scenario==="multi-date"?S.state.demos.mosaic_temporal:S.state.demos.mosaic);refreshMosaicExample();render();};
 $("#mosaic-method").onchange=e=>{m.method=e.target.value;refreshMosaicExample();render();};}
 else{$("#composite-min").onchange=e=>{m.minObs=Number(e.target.value);refreshCompositeExample();render();};$("#composite-screen").onchange=e=>{m.screen=e.target.checked;refreshCompositeExample();render();};}
}
function toggleMosaic(id,comp=S.mosaic.mode==="composite"){const target=comp?S.mosaic.composite:S.mosaic.ids;if(target.has(id))target.delete(id);else target.add(id);if(comp)refreshCompositeExample();else refreshMosaicExample();render();}
function renderTools(){
 const t=S.tools,r=getResult("tools"),a=asset(t.source);
 const options=[["quality","Image quality diagnostics"],["chip","Extract pixel chip"],["false_color","Band mapping / percentile stretch"],["index","Normalized difference index"],["cog","Cloud Optimized GeoTIFF"],["difference","Signed image difference"],["pansharpen","Experimental pan-sharpen"]];
 let fields="";
 if(t.action==="chip")fields=`<div class="split">${field("Pixel X",input("tool-x",0,"number","min=0"))}${field("Pixel Y",input("tool-y",0,"number","min=0"))}${field("Width",input("tool-w",Math.min(256,a?.width||256),"number","min=1"))}${field("Height",input("tool-h",Math.min(256,a?.height||256),"number","min=1"))}</div>`;
 if(t.action==="false_color")fields=field("Display bands · RGB",input("tool-bands","3,2,1","text"))+`<div class="split">${field("Low percentile",input("tool-lower",2,"number","min=0 max=100"))}${field("High percentile",input("tool-upper",98,"number","min=0 max=100"))}</div>`;
 if(t.action==="index")fields=field("Index label",select("tool-name",[["normalized_difference","Generic normalized difference"],["NDVI","NDVI (NIR/red)"],["NDWI","NDWI (green/NIR)"]],"normalized_difference"))+`<div class="split">${field("Positive band",input("tool-positive",2,"number","min=1 max=16"))}${field("Negative band",input("tool-negative",1,"number","min=1 max=16"))}</div><div class="notice warn">Calibrated spectral bands are required for quantitative NDVI/NDWI. The staged archive imagery is visual RGB only.</div>`;
 if(t.action==="quality")fields=field("Band shift search (preview px)",input("tool-band-shift",5,"number","min=2 max=12"));
 if(t.action==="difference")fields=field("Moving (already on identical grid)",assetSelector("tool-second",t.second))+field("Band",input("tool-band",1,"number","min=1 max=16"));
 if(t.action==="pansharpen")fields=field("Actual panchromatic raster",assetSelector("tool-second",t.second))+field("RGB bands",input("tool-bands","1,2,3","text"))+field("PAN band",input("tool-pan",1,"number","min=1 max=16"))+'<div class="notice warn">Requires genuine panchromatic imagery and matching ground extent. Display fusion only.</div>';
 $("#workspace").innerHTML=head("Imagery tools","Exercise reusable raster transformations and diagnostics with staged or imported local imagery.")+
 `<div class="layout-main"><div class="stack">
 ${panel("Input and output",compare("tool-compare",t.source,r?.output||null,"Input raster",r?.output?fileLabel(r.output):"Output preview",{tall:false}),zoomControls("tool-compare"))}
 ${r?.cloud?panel("Quality diagnostics",`<div class="metrics" style="margin-bottom:0">${metric("Cloud screen",r.cloud.status,r.cloud.cloud!=null?num(r.cloud.cloud,1)+"% cloud":"Insufficient coverage")}${metric("Valid area",num(r.cloud.valid,1)+"%")}${metric("Sharpness",num(r.sharpness_laplacian,2),"Relative Laplacian variance")}${metric("Contrast",num(r.contrast_p95_p05,1),"P95 − P05")}</div><div class="qa-rows" style="margin-top:12px">${r.band_offsets.map(b=>`<div class="qa-row"><span>${esc(b.band)} → green</span><strong>${b.status==="estimated"?num(b.dx_source_px,2)+", "+num(b.dy_source_px,2)+" px":esc(b.status)}</strong></div>`).join("")}</div><div class="notice ${r.band_alignment_warning?"warn":""}">${r.band_alignment_warning?"Possible relative band shift. ":""}${esc(r.notes)}</div>`):""}
 ${r?.notice?`<div class="notice">${esc(r.notice)}</div>`:""}${assetLinks("tools")}
 </div><div class="stack">${panel("Processor settings",field("Source raster",assetSelector("tool-source",t.source))+field("Processor",select("tool-action",options,t.action))+fields+
 `${action("Run processor","tools-run","primary button-full")}${banner("tools")}${previewTag("tools")}`)}
 ${a?panel("Source metadata",`<div class="fact-list">${fact("Dimensions",a.width+" × "+a.height)}${fact("Bands",a.bands)}${fact("Data type",a.dtype)}${fact("CRS",a.crs)}${fact("Pixel size",a.pixel_size?.map(x=>num(x,3)).join(" × "))}${fact("Product GSD",a.product_gsd?num(a.product_gsd,3)+" m":"—")}${fact("Acquisition",date(a.capture))}</div><p class="help">${esc(a.provenance||"Local processing result")}</p>${dl(a.id,"Download source")}`):""}
 </div></div>`;
 $("#tool-source").onchange=e=>{t.source=e.target.value;delete S.results.tools;render();};
 $("#tool-action").onchange=e=>{t.action=e.target.value;delete S.results.tools;render();};
 if($("#tool-second"))$("#tool-second").onchange=e=>t.second=e.target.value;
}
function captureArchiveForm(){
 const a=S.archive;for(const [id,prop] of [["archive-outcome","outcome"],["archive-collection","collection"],["search-start","start"],["search-end","end"],["search-bbox","bbox"],["search-cloud","cloud"],["search-gsd","gsd"],["search-sun","sun"],["archive-chip-window","chipWindow"],["archive-chip-side","chipSide"]])if($("#"+id))a[prop]=$("#"+id).value;
}
function actionClick(name){
 try{
  if(name==="pad-prev")jumpPad(S.pad.current-1);
  else if(name==="pad-next")jumpPad(S.pad.current+1);
  else if(name==="pad-register"){
   const ref=padFrame(S.pad.ref),mov=padFrame(S.pad.current);
   if(ref.asset===mov.asset||!ref.complete||!mov.complete||ref.source!==mov.source)throw new Error("Choose two complete observations from the same sensor.");
   const d=S.state.demos?.registration?.temporal;S.reg.scenario=JSON.stringify(d)===JSON.stringify([ref.asset,mov.asset])?"temporal":"custom";
   S.reg.reference=ref.asset;S.reg.moving=mov.asset;S.reg.method="translation";refreshRegExample();setTab("registration");
  }
  else if(name==="pad-export"){const p=S.state.pad;saveJSON({site:p.site,region:p.region,mode:S.pad.reviewMode,observations:p.frames.map((_,i)=>padFrame(i)),segments:reviewSegments(),clearing:p.clearing,local_change:getResult("pad-change")||null},"spotlite-pad-"+p.site+"-timeline.json");}
  else if(name==="pad-change-demo"){startJob("pad-change","temporal_change",S.state.demos.pad_change,padChangeParams());}
  else if(name==="pad-change-selected"){
   const ref=padFrame(S.pad.ref);if(!ref.complete||!["NewSat","Synthetic"].includes(ref.source))throw new Error("Select a complete reference from the same source.");
   const ids=selectedPad().filter(id=>id!==ref.asset&&asset(id)?.source===ref.source);
   if(ids.length<1||ids.length>60)throw new Error("Choose 1–60 complete same-source observations plus the reference. Use Focus around date.");
   startJob("pad-change","temporal_change",[ref.asset,...ids],padChangeParams());
  }
  else if(name==="pad-reference"){S.pad.ref=S.pad.current;updatePadFocus();toast("Current observation set as reference.");}
  else if(name==="pad-toggle-current")togglePad(padFrame(S.pad.current).asset);
  else if(name==="pad-play")padPlayback(!S.pad.playing);
  else if(name==="pad-select-visible"){for(const f of visibleFrames())if(f.complete)S.pad.selected.add(f.asset);renderPadGrid();updatePadFocus();}
  else if(name==="pad-clear"){S.pad.selected.clear();renderPadGrid();updatePadFocus();}
  else if(name==="pad-focus"){S.pad.selected=new Set(S.state.pad.frames.slice(Math.max(0,S.pad.current-6),S.pad.current+7).filter(f=>f.complete).map(f=>f.asset));S.pad.filter="selected";render();}
  else if(name==="pad-exclude-clouds"){for(const [id,q] of S.pad.screens)if(q.status!=="clear")S.pad.selected.delete(id);renderPadGrid();updatePadFocus();}
  else if(name==="pad-sheet"){const ids=selectedPad();if(!ids.length)throw new Error("Select at least one complete frame.");startJob("pad-sheet","contact_sheet",ids,{columns:5,tile_size:200});}
  else if(name==="pad-animation"){const ids=selectedPad();if(ids.length<2||ids.length>60)throw new Error("Select 2–60 frames for an animation. Focus around a date or narrow the contact sheet.");setAnimationPreset("custom",false,ids);setTab("animation");}
  else if(name==="pad-screen"){const ids=selectedPad();if(!ids.length)throw new Error("Select complete observations to screen.");startJob("pad-screen","cloud_series",ids,{});}
  else if(name==="pad-review"){const ids=selectedPad();if(ids.length<1||ids.length>60)throw new Error("Select 1–60 complete observations.");if(!$("#pad-external").checked)throw new Error("Explicitly authorize external vision review first.");if(!S.state.capabilities.vision_configured)throw new Error("Set OPENAI_API_KEY in your explicit environment file.");startJob("pad-review","wellpad",ids,{allow_external:true});}
  else if(name==="archive-cached"){captureArchiveForm();loadCachedRows(true);render();}
  else if(name==="archive-select-all"){S.archive.selected=new Set(S.archive.rows.map(r=>r.key));render();}
  else if(name==="archive-deselect"){S.archive.selected.clear();render();}
  else if(name==="archive-outcome"){captureArchiveForm();startJob("archive-find","archive_outcome",[],{outcome:S.archive.outcome,collection:S.archive.collection});}
  else if(name==="archive-search"){captureArchiveForm();const a=S.archive,bbox=a.bbox.split(",").map(Number);if(bbox.length!==4||bbox.some(v=>!Number.isFinite(v)))throw new Error("Enter four WGS84 bounding coordinates.");
   const options={start:a.start,end:a.end,bbox,collection:a.collection};if(a.cloud!=="")options.max_cloud=Number(a.cloud);if(a.gsd!=="")options.max_gsd=Number(a.gsd);if(a.sun!=="")options.min_sun_elevation=Number(a.sun);startJob("archive-find","archive_search",[],options);}
  else if(name==="archive-download"){const {outcome,collection,items}=archiveOptions();startJob("archive-delivery","archive_download",[],{outcome,collection,items});}
  else if(name==="archive-chip"){const {outcome,collection,items}=archiveOptions();if(items.length!==1)throw new Error("Select one COG tile.");captureArchiveForm();let options={outcome,collection,item:items[0],max_side:Number(S.archive.chipSide||1024)};
   if(S.archive.chipWindow.trim()){const w=S.archive.chipWindow.split(",").map(Number);if(w.length!==4||w.some(v=>!Number.isInteger(v)||v<0)||Math.min(...w.slice(2))<1)throw new Error("Enter integer x, y, width, height."); options.window=w;}
   startJob("archive-chip","archive_chip",[],options);}
  else if(name==="sr-center"){S.sr.region=centerRegion(asset(S.sr.source));refreshSRExample();render();}
  else if(name==="sr-run"){const s=S.sr;startJob("sr","sr",[s.source],srParams());}
  else if(name==="registration-run"){const s=S.reg;startJob("registration","registration",[s.reference,s.moving],regParams());}
  else if(name==="animation-pad")setAnimationPreset("pad");
  else if(name==="animation-harbor")setAnimationPreset("harbor");
  else if(name==="animation-fetch"){const a=S.animation;startJob("harbor-fetch","archive_series",[],{start:a.start,end:a.end,max_frames:a.maxFrames,max_gsd:a.gsd,max_cloud:a.cloud});}
  else if(name==="animation-run"){const ids=animationInputs();if(ids.length<2||ids.length>60)throw new Error("Select 2–60 compatible RGB captures.");startJob("animation","registered_animation",ids,animationParams());}
  else if(name==="animation-add"){const id=$("#series-add").value;if(id&&!S.animation.ids.includes(id)){if(S.animation.ids.length>=60)throw new Error("Maximum 60 captures.");S.animation.scenario="custom";S.animation.ids.push(id);if(!S.animation.reference)S.animation.reference=id;refreshAnimationExample();render();}}
  else if(name.startsWith("animation-view-")){S.animation.mode=name.slice(15);render();}
  else if(name==="animation-roi-reset"){S.animation.roi=[0,0,1,1];refreshAnimationExample();render();}
  else if(name==="animation-replay"){const im=$("#series-animation");if(im){const copy=im.cloneNode();im.replaceWith(copy);}}
  else if(name==="mosaic-mode"){S.mosaic.mode="mosaic";render();}
  else if(name==="composite-mode"){S.mosaic.mode="composite";render();}
  else if(name==="mosaic-add"){const id=$("#mosaic-add").value;if(id){(S.mosaic.mode==="composite"?S.mosaic.composite:S.mosaic.ids).add(id);refreshMosaicExample();refreshCompositeExample();render();}}
  else if(name==="mosaic-run"){startJob("mosaic","mosaic",[...S.mosaic.ids],{method:S.mosaic.method});}
  else if(name==="open-l1c")setTab("l1c");
  else if(name==="composite-run"){startJob("composite","composite",[...S.mosaic.composite],{min_observations:S.mosaic.minObs,screen_clouds:S.mosaic.screen});}
  else if(name==="tools-run"){
   const t=S.tools,ids=[t.source],o={};
   const number=id=>Number($("#"+id).value);
   if(t.action==="chip")o.window=["tool-x","tool-y","tool-w","tool-h"].map(number);
   if(t.action==="quality")o.max_band_shift=number("tool-band-shift");
   if(t.action==="false_color"){o.bands=$("#tool-bands").value.split(",").map(Number);o.lower=number("tool-lower");o.upper=number("tool-upper");}
   if(t.action==="index"){o.name=$("#tool-name").value;o.positive_band=number("tool-positive");o.negative_band=number("tool-negative");}
   if(t.action==="difference"){ids.push(t.second);o.band=number("tool-band");}
   if(t.action==="pansharpen"){ids.push(t.second);o.bands=$("#tool-bands").value.split(",").map(Number);o.pan_band=number("tool-pan");}
   startJob("tools",t.action,ids,o);
  }
 }catch(e){toast(e.message,true);}
}
$("#navigation").addEventListener("click",e=>{const tab=e.target.closest("[data-tab]")?.dataset.tab;if(tab)setTab(tab);});
$(".brand").addEventListener("click",e=>{e.preventDefault();setTab("pad");});
$("#workspace").addEventListener("click",e=>{
 const act=e.target.closest("[data-action]");if(act&&!act.disabled){actionClick(act.dataset.action);return;}
 const jump=e.target.closest("[data-jump]");if(jump){jumpPad(Number(jump.dataset.jump));return;}
 const frame=e.target.closest("[data-frame]");if(frame&&!e.target.closest(".frame-select")){jumpPad(Number(frame.dataset.frame));return;}
 const row=e.target.closest("[data-archive-row]");if(row&&!e.target.closest("input")){archiveSelection(row.dataset.archiveRow);return;}
 const srSource=e.target.closest("[data-sr-source]");if(srSource){openSRSource(srSource.dataset.srSource);return;}
 const remAnim=e.target.closest("[data-animation-remove]");if(remAnim){const a=S.animation,id=remAnim.dataset.animationRemove;a.ids=a.ids.filter(x=>x!==id);if(a.reference===id)a.reference=animationInputs()[0]||"";refreshAnimationExample();render();return;}
 const rem=e.target.closest("[data-remove-mosaic]");if(rem){toggleMosaic(rem.dataset.removeMosaic);return;}
});
$("#workspace").addEventListener("change",e=>{
 const d=e.target.dataset;
 if(d.selectFrame)togglePad(d.selectFrame);
 else if(d.archiveCheck)archiveSelection(d.archiveCheck);
 else if(d.mosaicCheck)toggleMosaic(d.mosaicCheck,false);
 else if(d.compositeCheck)toggleMosaic(d.compositeCheck,true);
});
$("#workspace").addEventListener("keydown",e=>{if(e.target.dataset.frame!=null&&(e.key==="Enter"||e.key===" ")){e.preventDefault();jumpPad(Number(e.target.dataset.frame));}});
window.addEventListener("keydown",e=>{
 if(S.tab==="pad"&&!["INPUT","TEXTAREA","SELECT","BUTTON"].includes(document.activeElement?.tagName)){
  if(e.key==="ArrowLeft"){e.preventDefault();jumpPad(S.pad.current-1);}
  if(e.key==="ArrowRight"){e.preventDefault();jumpPad(S.pad.current+1);}
 }
});
$("#job-toggle").onclick=()=>{const d=$("#job-drawer");d.hidden=!d.hidden;$("#job-toggle").setAttribute("aria-expanded",String(!d.hidden));renderJobs();};
$("#job-close").onclick=()=>{$("#job-drawer").hidden=true;$("#job-toggle").setAttribute("aria-expanded","false");};
$("#import-button").onclick=()=>$("#file-input").click();
$("#file-input").onchange=async e=>{
 const file=e.target.files?.[0];if(!file)return;
 try{
  if(file.size>128*1024**2)throw new Error("Choose a trusted local GeoTIFF under 128 MiB.");
  toast("Importing "+file.name+"…");
  const result=await api("/api/import",{method:"POST",headers:{"Content-Type":"application/octet-stream","X-Spotlite-Lab":"1","X-Spotlite-Name":encodeURIComponent(file.name)},body:file});
  await refreshState();S.tools.source=result.id;S.tools.action="quality";setTab("tools");toast("GeoTIFF imported into private lab storage.");
 }catch(err){toast(err.message,true);}finally{e.target.value="";}
};
let resizeTimer;window.addEventListener("resize",()=>{clearTimeout(resizeTimer);resizeTimer=setTimeout(()=>{
 if(S.tab==="archive")drawFootprints($("#archive-canvas"),S.archive.rows,S.archive.selected,{onToggle:archiveSelection});
 else if(S.tab==="mosaic"&&S.mosaic.mode==="mosaic"){const rows=(S.mosaic.scenario==="multi-date"?S.state.demos?.mosaic_temporal||[]:S.state.demos?.mosaic||[]).map((id,i)=>({asset:id,key:id,bbox:asset(id)?.bounds,mapLabel:String.fromCharCode(65+i)}));drawFootprints($("#mosaic-canvas"),rows,S.mosaic.ids,{onToggle:id=>toggleMosaic(id,false)});}
 else if(S.tab==="registration")drawTies($("#tie-canvas"),getResult("registration"));
},160);});
(async()=>{try{await refreshState();loadCachedRows(true);if(location.hash==="#l1c")setTab("l1c");else render();renderJobs();if(offline)toast("Offline display only. Launch the lab for fresh processing.");}catch(e){$("#workspace").innerHTML=head("Spotlite Lab","Local workspace could not be loaded.")+`<div class="notice error">${esc(e.message)}</div>`;}})();
